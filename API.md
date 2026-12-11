# HTTP API 参考

基础地址默认 `http://localhost:8080`。所有请求/响应体除文件与镜像字节流外均为
UTF-8 JSON。文件路径使用 `/` 分隔的纯 8.3 分量（例如 `SUBDIR/INSIDE.TXT`）。

## 错误模型

校验类失败返回 HTTP `422 Unprocessable Entity`；不存在返回 `404`；冲突返回
`409`；请求格式错误返回 `400`。错误体：

```json
{ "error": "<machine_code>", "detail": "<human message>",
  "offset": 1234, "cluster": 7 }
```

`offset` 是相对镜像起点的绝对字节偏移，`cluster` 是数据区逻辑簇号（从 2 起）。
二者至少出现一个。错误码：

| code | 触发条件 |
| --- | --- |
| `invalid_signature` | 引导扇区 0xAA55 签名或跳转指令非法 |
| `invalid_bpb` | BPB 字段非法（扇区大小、簇大小、FAT 数、介质描述符等） |
| `truncated_image` | 实际字节数小于 BPB 描述的镜像大小 |
| `fat_mismatch` | 双 FAT 内容不一致 |
| `bad_cluster_chain` | 簇链成环、链中出现空闲/保留值、FAT 头两个保留项非法 |
| `directory_cycle` | 同一目录簇可从两个父项到达（目录图成环） |
| `bad_cluster_reference` | 簇号越界、链入坏簇标记 0xFFF7 |
| `cross_linked_cluster` | 两个目录项的链共用同一簇 |
| `orphan_cluster` | 存在非空闲 FAT 项但无任何目录项引用 |
| `bad_directory_entry` | LFN 项、重复名、缺 `.`/`..`、`.`/`..` 错指等 |
| `length_cluster_mismatch` | 文件大小所需簇数与实际链长不符 |
| `allocation_failed` | 空闲总量或连续段不足、目录槽满 |
| `not_found` / `conflict` / `invalid_name` | 路径与 8.3 命名问题 |

坏盘导入时**只写临时文件**，校验失败即删除，已存在的同名盘保持不变，服务继续
服务后续请求。

---

## 端点

### GET /health
`200 {"status":"ok"}`

### GET /disks
```json
{ "disks": [ { "name": "frag", "size": 8388608, "modified": 1796855515 } ] }
```

### POST /disks/{name}/import[?overwrite=1]
- 请求体：原始镜像字节，需带 `Content-Length`。
- `name`：1–63 字符，字母数字开头，仅含字母数字、`.`、`_`、`-`，不含 `.img`。
- 先流式落临时文件 → 全量校验 → 原子替换。成功 `201`：
```json
{ "name": "frag", "size": 8388608,
  "stats": { "total_clusters": 8143, "free_clusters": 8097,
    "used_clusters": 46, "bad_clusters": 0,
    "largest_contiguous_free": 850, "bytes_per_cluster": 1024 } }
```

### GET /disks/{name}
返回几何（扇区/簇大小、FAT 扇区数、根目录项数、介质描述符等）与簇统计。

### GET /disks/{name}/stats
```json
{ "total_clusters": 8143, "free_clusters": 8097, "used_clusters": 46,
  "bad_clusters": 0, "largest_contiguous_free": 850,
  "bytes_per_cluster": 1024 }
```

### GET /disks/{name}/tree
```json
{ "name": "/", "type": "directory", "children": [
  { "name": "REAL1.TXT", "type": "file", "first_cluster": 5, "size": 3209 },
  { "name": "SUBDIR", "type": "directory", "first_cluster": 20,
    "children": [ {"name":"INSIDE.TXT","type":"file","first_cluster":21,
                   "size": 4151} ] } ] }
```

### GET /disks/{name}/sha256
流式计算整盘摘要：`200 {"name":"frag","size":8388608,"sha256":"…"}`

### GET /disks/{name}/export
流式返回完整镜像（`application/octet-stream`）。导出在请求开始时取得一个
**一致快照版本**：服务通过仅记录被改扇区前像的 undo 日志（`.fat16-journal-*`）
把快照版本之后的所有改动回滚，逐 512 字节扇区重建该版本的完整镜像。因此即使
客户端以极慢速度拉取（长连接、背压），导出线程也不持有写锁、不阻塞同盘的
写/删/查询；两路慢导出与写入并发时各自得到请求时刻的完整可校验镜像，写操作
延迟保持在百毫秒内。导出文件可重新导入，必过校验且文件内容与对应盘面一致。

### POST /disks/{name}/compact
把全部已分配簇在线搬移到数据区连续前缀。返回前后统计：
```json
{ "before": {"largest_contiguous_free": 850, "free_clusters": 8097, "...": "..."},
  "after":  {"largest_contiguous_free": 8097, "free_clusters": 8097, "...": "..."} }
```
所有文件内容与 SHA-256 不变；双 FAT、首簇、子目录 `.`/`..` 同步更新。

### POST /disks/{name}/directories/{path}
创建子目录，自动写入正确的 `.`（指向自身）与 `..`（指向父目录，根为 0）。
`201 {"path":"/NEWDIR","first_cluster":48}`

### GET /disks/{name}/files/{path}[?sha256=1]
流式返回文件字节，`Content-Length` 为文件精确长度。加 `sha256=1` 时在字节流末尾
追加一行 `# sha256=<hex>` 摘要（不缓冲整个文件）。

### POST /disks/{name}/files/{path}[?contiguous=1]
- 请求体即文件字节，需带 `Content-Length`。
- 覆盖已存在文件时先释放其旧簇；当合并后的总空闲足够但连续段不足，且
  `contiguous=1` 时，自动在线搬移既有簇腾出连续段。
- 不带 `contiguous=1` 时允许使用非连续空闲簇。
```json
{ "name": "BIG.DAT", "first_cluster": 48, "size": 1228800,
  "clusters": 1200, "contiguous": true,
  "stats": { "...": "写入后的最新簇统计" } }
```

### DELETE /disks/{name}/files/{path}
删除文件或空目录（非空目录返回 `bad_directory_entry`），释放整条簇链并把目录
槽首字节标为 `0xE5`。返回删除后的簇统计。

### DELETE /disks/{name}
从持久卷删除整盘。

---

## 并发与一致性

- 每盘一个串行化写事务的引擎锁（写/删/建目录/compact 互斥）；查询直接读取
  最近一次提交的缓存元数据（stats/tree/几何），不重新解析正在被改写的文件。
- 慢 `/export` 与文件读通过**快照**服务：事务以 in-place 方式改盘，并在覆写每个
  BPB 扇区前把原扇区写入同卷小型 undo 日志；快照按版本号用 undo 链重建历史
  盘面。导出全程不阻塞写，写也不必等待慢拉取排空；并发导出各自一致。
- 事务提交只保留必要的 undo 历史；没有快照时日志立即截断。场景化负载（8000+
  簇重排 + 数十次小改）的额外卷占用仅数 MiB，峰值远低于「已存各盘总长 + 12MiB」，
  排空或重启后回到「总长 + 2MiB」以内且目录中只剩完整镜像与 0 字节日志。
- 强停（SIGKILL）后重启，`DiskStore` 启动时扫描 undo 日志：无 COMMIT 帧的最后
  事务按前像回滚，已提交事务保留，随后删除日志；发布盘始终是完整可校验的
  「前态」或「后态」，服务继续处理请求。需要掉电级持久性时可设
  `FAT16_FSYNC=1` 让每个提交额外 `fsync`（默认关闭以保证慢存储上的延迟上限，
  SIGKILL/容器重启场景由页缓存 + undo 日志保证恢复）。
- 导入仍走「流式落临时文件 → 全量校验 → `os.replace` 原子发布」；校验失败只删
  临时文件，已存在的同名盘与在途快照流不受影响。
- 导入与导出都按 64 KiB 块流式处理，解析只保留 FAT（FAT16 上限约 128 KiB）与
  目录元数据，簇载荷不整盘入内存，额外内存不随镜像字节长度增长。

## curl 示例

```bash
# 导入
curl -X POST --data-binary @samples/valid-fragmented.img \
  http://localhost:8080/disks/frag/import

# 查统计与文件树
curl http://localhost:8080/disks/frag/stats
curl http://localhost:8080/disks/frag/tree

# 要求连续簇写入（必要时在线重排）
curl -X POST --data-binary @big.bin \
  "http://localhost:8080/disks/frag/files/BIG.DAT?contiguous=1"

# 读、删、导出、重导入
curl http://localhost:8080/disks/frag/files/REAL1.TXT -o real1.bin
curl -X DELETE http://localhost:8080/disks/frag/files/REAL1.TXT
curl http://localhost:8080/disks/frag/export -o copy.img
curl -X POST --data-binary @copy.img \
  http://localhost:8080/disks/copy/import
```
