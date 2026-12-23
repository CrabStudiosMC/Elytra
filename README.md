# Elytra

[![Licence: AGPLv3](https://img.shields.io/badge/licence-AGPLv3-blue)](LICENSE)

Elytra is the node daemon for [Crabodactyl](https://github.com/CrabStudiosMC/Crabodactyl). It runs game servers in Docker and gives the panel access to their consoles, files, backups and resource usage.

## Highlights

- **Deduplicated backups** with Rustic on local storage or S3.
  - Browse a snapshot and download individual files, folders or an entire world.
  - Check repository integrity, prune unused data and recover interrupted jobs.
- **File search** by name or text, with matching lines and previews.
- **Mod identification** using file hashes calculated on the node.
- **Live disk activity** with read and write rates for each server.
- **Crash reporting** for panel activity logs and administrator notifications.

## Release channels

Use `ghcr.io/crabstudiosmc/elytra:beta` for beta releases, or pin an exact tag such as `v1.0.0-beta.1`. Development builds use `dev` and `canary`. Only stable releases update `latest`.

## Docker Compose

Save the node configuration from Crabodactyl as `./config/config.yml` beside the [Compose file](docker-compose.example.yml). Mount the server data directory at the same absolute path on the host and in Elytra so Docker can find the game files.

The daemon bridge defaults to `elytra0` on `172.21.0.0/16`. Keep it separate from the game network and other host networks. Set `ELYTRA_SUBNET` or `ELYTRA_BRIDGE` in Compose’s `.env` if either conflicts.

When upgrading, keep your existing data mounts, credentials and file ownership settings. The previous example used `./data` and set `ELYTRA_UID` and `ELYTRA_GID` to `988`. Keep those environment entries if your files use them. New containers default to `8888:8888`.

## Backup storage

The [Compose example](docker-compose.example.yml) keeps local backups and cache under `/var/lib/elytra`. When upgrading, keep the same host directories and change only the container targets to `/var/lib/elytra/rustic-repos` and `/var/lib/elytra/rustic-cache`.

Elytra recognises the old mount automatically. If both locations contain data, local jobs stop until you mount only the intended directory and restart. Existing custom paths still work.

Choose the backup destination in Crabodactyl. Elytra fetches the repository and any S3 credentials from the panel when it runs a job.

## Tech stack

Go, Docker, Rustic, SQLite, SFTP and WebSockets.

## Lineage and credits

Crab Studios maintains this fork of [Pyrohost’s Elytra](https://github.com/pyrohost/elytra), based on [Pterodactyl Wings](https://github.com/pterodactyl/wings).

## Development

Use the Go toolchain specified in [go.mod](go.mod). Run `go test -race ./...` to check the daemon and `make build` to produce `build/elytra`. The race detector requires a C compiler.

Set `ELYTRA_TOKEN_ID` and `ELYTRA_TOKEN` in your environment before using the Compose examples. Keep node credentials out of the repository.

## Licence

Elytra is licensed under the [GNU Affero General Public License v3](LICENSE). The original Wings code retains its [MIT licence](ORIGINAL_LICENSE).

If you modify Elytra and run it as a network service, prominently offer everyone who interacts with that version over the network free access to its corresponding source.
