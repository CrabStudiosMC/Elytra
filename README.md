# Elytra

[![GitHub release](https://img.shields.io/github/v/release/pyrohost/elytra?style=flat-square)](https://github.com/pyrohost/elytra/releases)
[![GitHub issues](https://img.shields.io/github/issues/pyrohost/elytra?style=flat-square)](https://github.com/pyrohost/elytra/issues)
[![GitHub stars](https://img.shields.io/github/stars/pyrohost/elytra?style=flat-square)](https://github.com/pyrohost/elytra/stargazers)
[![License](https://img.shields.io/github/license/pyrohost/elytra?style=flat-square)](LICENSE)

**Next-generation daemon for the Pyrodactyl ecosystem**

Elytra is an actively maintained fork of Pterodactyl Elytra by Pyro Inc., designed specifically for the Pyrodactyl panel. Born from the need for continued innovation and development, Elytra delivers enhanced features and reliable updates that keep your server infrastructure running smoothly.

## 📚 Documentation

- [Pyrodactyl Panel Documentation](https://pyrodactyl.dev)
- [Installation Guide](https://pyrodactyl.dev/docs/elytra/installation)
- [Configuration Guide](https://pyrodactyl.dev/docs/elytra/configuration)

## File search

The authenticated `GET /api/servers/:server/files/search` route searches names or supported UTF-8 text/configuration files without transferring full directory listings or file contents through the panel. Query parameters are `directory` (default `/`), `query` (1–256 literal characters), `mode` (`name` or `content`), and `case_sensitive` (`0` or `1`). Content results include the first matching line and a short preview.

Each server permits one active scan. Work stops after 200 matches, 100,000 entries or 8 seconds; content search also limits each file to 1 MiB and total reads to 64 MiB. Symbolic links, denied/unreadable entries and unsupported files are skipped, and directory depth is limited to 128 levels. Responses include scan counters, skipped entries and a `truncated` flag with the stopping reason, so callers must present partial results accurately. Searching a smaller folder can complete scans that exceed a server-wide limit.

## 🛠️ Issues & Support

Report bugs and request features on our [GitHub repository](https://github.com/pyrohost/elytra).

## 📄 License

Elytra is licensed under the [GNU Affero General Public License v3.0](LICENSE). Original Pterodactyl Wings code retains its [MIT License](ORIGINAL_LICENSE).
