**English** | [简体中文](GLOSSARY.zh-CN.md)

# Arkin

Arkin is an embedded Kubernetes-style resource storage engine and API server. It runs on desktop SQLite and cloud PostgreSQL with high read speed, low idle load, and strict consistency.

## Language

**Resource**:
A Kubernetes-style object identified by its Group-Version-Kind, Namespace, and Name.
_Avoid_: Entity, Item, Record

**Revision**:
An immutable entry that records one state change of a **Resource**. Each **Revision** has a unique **Revision Number**.
_Avoid_: Row, Snapshot, Version

**Revision Number**:
A strictly increasing number that orders every **Revision** in a **Resource** table. Clients use it as a cursor for reads and **Watch Stream** resumes.
_Avoid_: ID, Sequence, Version Number

**Revision Watermark**:
The highest **Revision Number** already compacted. Any historical read or **Watch Stream** older than this boundary fails with `410 Gone`.
_Avoid_: Compaction ID, Floor, GC Cursor

**Tombstone**:
A final **Revision** that marks a **Resource** as deleted. Active **Watch Stream** consumers can see it until it passes the **Revision Watermark** and gets removed.
_Avoid_: Delete Marker, Soft-Delete Row

**Watch Stream**:
An ordered stream that sends live **Resource** changes to a client from a chosen **Revision Number**.
_Avoid_: Listener, Subscription, Poll Loop

**Projection Field**:
A queryable field extracted from a **Resource** and stored beside its **Revision** for indexed filtering and sorting.
_Avoid_: Extra Column, Field Name

**Read Cache**:
An in-memory current-state view of **Resource** objects for single-process setups. Engine writes update it immediately for read-your-own-writes consistency.
_Avoid_: Informer Cache, Memory Store

**Direct Loopback**:
An in-process path that sends same-process calls straight to the embedded API handler. It skips local TCP sockets and TLS encryption.
_Avoid_: In-Memory HTTP, Fake Client
