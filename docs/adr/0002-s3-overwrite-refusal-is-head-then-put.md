# Overwrite refusal on S3 storage is HEAD-then-PUT

rest-server refuses to overwrite an existing repository file (HTTP 403). On filesystem storage the `config` file is created with `O_EXCL`, which is atomic. On S3 storage rest-server checks for the object with HEAD and then uploads it, which is not atomic. We accept this because conditional writes (`If-None-Match: *`) are unavailable on Backblaze B2, Garage and older Ceph RGW. For data, index, key, lock and snapshot files the race is harmless: the same name implies the same content. For `config`, two concurrent `restic init` runs against the same repository can race, and the last writer wins.

## Considered Options

- **Conditional writes, always**: breaks S3 storage on several common S3-compatible stores.
- **Conditional writes behind an opt-in flag**: adds a knob that protects only against concurrent `restic init`; rejected as not worth the configuration surface.
