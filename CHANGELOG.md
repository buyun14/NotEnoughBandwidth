# Changelog

## Unreleased

### Changed

- Build against NeoForge 26.3.0.119 for Minecraft 26.3.

### Fixed

- Split large bursts of outgoing packets before compression to avoid disconnects during dimension changes. Keep the same packet format and default 4 MiB limit. Update the server for clientbound traffic and use matching limits on both ends.
- Validate declared decompressed lengths and subpacket boundaries before decoding.
- Preserve CreativeCore packet buffers and bypass incompatible codecs on subsequent sends.
- Avoid retaining the entire decompressed batch when inspecting subpacket prefixes.
