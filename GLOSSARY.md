[English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)

# Arkin

Arkin is an embedded Kubernetes-style resource storage and API plane for local desktop and cloud deployments. It preserves full wire, schema, and package compatibility with `kinm` while delivering order-of-magnitude gains in read throughput, watch efficiency, startup speed, and reliability.

## Language

**Resource**:
A Kubernetes-style domain object uniquely identified by its Group-Version-Kind, Namespace, and Name.
_Avoid_: Entity, Item, Record

**Revision**:
An immutable, append-only entry representing a single state transition of a **Resource**, assigned a monotonically increasing **Revision Number**.
_Avoid_: Row, Snapshot, Version

**Revision Number**:
A strictly monotonic identifier that orders every **Revision** within a **Resource** collection and serves as the cursor for consistent reads and **Watch Stream** resumption.
_Avoid_: ID, Sequence, Version Number

**Revision Watermark**:
The highest **Revision Number** through which historical compaction has completed; any historical query or **Watch Stream** requesting state older than this boundary must fail with `410 Gone`.
_Avoid_: Compaction ID, Floor, GC Cursor

**Tombstone**:
A terminal **Revision** recording that a **Resource** has been deleted; it remains observable to active **Watch Stream** consumers until it passes the **Revision Watermark** and is physically purged.
_Avoid_: Delete Marker, Soft-Delete Row

**Watch Stream**:
An ordered subscription channel delivering live **Resource** mutations to a consumer starting from a chosen **Revision Number**.
_Avoid_: Listener, Subscription, Poll Loop

**Projection Field**:
A queryable attribute extracted from a **Resource** and stored alongside its **Revision** to enable indexed filtering and ordering.
_Avoid_: Extra Column, Field Name

**Read Cache**:
An in-memory current-state view of **Resource** objects maintained in single-process topologies with write-through consistency for engine-mediated writes.
_Avoid_: Informer Cache, Memory Store

**Direct Loopback**:
An in-process transport path that delivers same-process requests straight to the embedded API handler without traversing local TCP sockets or TLS encryption.
_Avoid_: In-Memory HTTP, Fake Client
