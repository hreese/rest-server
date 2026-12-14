# rest-server

An HTTP server implementing restic's REST backend protocol. It authenticates restic clients and persists their repositories in a **Storage**.

## Language

**Repository**:
A restic repository served by rest-server, addressed by its **Repository path**.
_Avoid_: Repo folder, bucket

**Repository path**:
The one or two leading URL path segments that name a **Repository** (e.g. `/alice` or `/alice/laptop`); with private repositories the first segment is the user name.
_Avoid_: Folder path, subrepo

**Repository file**:
A single file of a **Repository**: either its `config` or an object of type `data`, `index`, `keys`, `locks` or `snapshots`, named by the SHA-256 of its content.
_Avoid_: Blob (restic uses "blob" for chunks inside pack files), object

**Storage**:
Where rest-server persists the **Repository files** of all **Repositories** it serves; exactly one per server instance.
_Avoid_: Backend (restic calls rest-server itself a backend), data directory

**Filesystem storage**:
A **Storage** rooted at a local directory.

**S3 storage**:
A **Storage** rooted at a bucket and optional key prefix of an S3-compatible object store.

**Quota**:
The upper limit on the total size of all **Repository files** in a **Storage**.
_Avoid_: Max repo size (the limit spans all repositories)
