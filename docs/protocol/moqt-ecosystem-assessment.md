# MOQT 生态与实现边界

MoqCast 的媒体传输直接采用 IETF MOQT draft-18 线协议。传输层不依赖具体媒体格式，只处理完整轨道名、对象传输元数据、属性、状态和不透明载荷字节。

Relay 不解析载荷、不添加应用头，也不改写时间戳。发布端和订阅端需要在 MOQT 上层约定编解码器、容器、时间戳和目录语义。信令通过 `object_formats: ["opaque"]` 和 `moq_draft: "draft-18"` 表示这一约定。

当前实现涵盖标准 SETUP、PUBLISH、SUBSCRIBE、REQUEST_OK、FETCH、FETCH_OK、子组流、对象数据报、请求取消、有内存边界的增量解析，以及稀疏缓存区间。Native 客户端与浏览器客户端采用相同线协议，不会降级为私有编码。

应用层 schema 可以由仓库之外的应用自行维护。它与通用编解码器独立，Relay 转发对象时不需要应用层 schema。
