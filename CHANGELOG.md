# Changelog

## 1.3.0

### Changed

* Caddy 2.11.9 or later is required. Go 1.26 or later is still enough to build it.
* Dependencies are updated to their latest versions that build with Caddy 2.11.9 and Go 1.26.

## 1.2.0

### Added

* A [Standards compliance](README.md#standards-compliance) section in the README, and `examples/Caddyfile-rfc9111`, a configuration that conforms to RFC 9111.
* `Cache-Control: must-understand` lifts `no-store`, as the cache only stores the status codes it understands.

### Changed

* The age of a response when it arrives is the time since its `Date` when that is more than its `Age` header says (RFC 9111, section 4.2.3). A response from an upstream whose clock is behind, or that went through a cache that sets no `Age`, is fresh for less time than before, and the `Age` of a hit reflects it. With `Expires`, the lifetime now runs from the `Date`.
* With `mode strict`, a response to a request with `Authorization` is stored only when it carries `public`, `s-maxage` or `must-revalidate` (RFC 9111, section 3.5). `Authorization` in `Vary` or among the `key` `headers` no longer makes an exception in that mode.
* A successful request of any method but `GET`, `HEAD`, `OPTIONS` and `TRACE` invalidates the response stored for its URI, where only `POST`, `PUT`, `PATCH` and `DELETE` did. It also invalidates the URIs its response names in `Location` and `Content-Location` when they are on the same host (RFC 9111, section 4.4).

## 1.1.0

### Added

* Option `slice`: responses are asked of the upstream in ranges of that size, each stored by itself, like nginx's `slice` module does. A request for a range of a large response that is not cached fetches the slices the range is in, instead of waiting for a download that starts at the first byte.

### Changed

* Caddy 2.11.7 or later is required, and Go 1.26 or later to build it.
* A response that varies on fewer request headers than the ones already stored for its URL is stored beside them, instead of replacing them all.
* Stored responses are sent to the client with less work. One held in memory reaches the connection in as few writes as its size allows, through a buffer that is reused instead of one allocated for each response. One read from disk is sent with `sendfile`, which it was meant to be and was not. On one core, a response of 42KiB is served about 45% more often per second, and one stored in slices about 20%.

### Fixed

* Requests for a response that varies are served from its first download while it is in progress, like those for any other response, instead of each starting a download of their own.
* The `rewrite` and `handle` directives placed after the cache were not applied when the cache sent a request to the upstream a second time, which it does for a range or a conditional request whose response turns out not to be cacheable.
* With `min_uses`, a request that joined the download of a response at the very moment it completed was not counted, and the response was written to disk one request later than it should have been.
* A response purged while the cache was still indexing its files after a start could stay in the index, or be indexed again and survive its purge.

## 1.0.0

First release of this module, forked from [caddyserver/cache-handler](https://github.com/caddyserver/cache-handler) 0.17.0. Version numbers start over: this is a different module, with a different configuration, not version 0.18 of the original.

### Changed from caddyserver/cache-handler 0.17.0

* The module path is `github.com/Meow/cache-handler`.
* The cache no longer relies on [Souin](https://github.com/darkweak/souin). It has its own engine and one built-in storage: files in a directory bounded by `max_size` and optionally `max_file_count`, with the most requested responses also kept in memory, bounded by `max_memory`.
* Response bodies are streamed to the client and to the cache at once and are never held whole in memory.
* Requests arriving while a response is being downloaded are served from it as it arrives.
* A `Range` request that triggers a download is relayed its range as the response arrives.
* A download continues when the client that triggered it disconnects.
* Expired responses are revalidated with a conditional request.
* Request `Cache-Control` directives are ignored unless `mode strict` is set.
* Responses with a 404, 405, 410, 414 or 501 status are only cached when they say for how long, or when listed in `allowed_additional_status_codes`.
* The `Cache-Status` header names the cache `Caddy` and uses different details.
* The admin API is always enabled and moved from `/souin-api` to `/cache`: `GET /cache/stats`, `POST /cache/purge`.

### Added

* Options `path`, `max_size`, `max_memory`, `max_file_count`, `inactive`, `lock_timeout`.
* Option `min_uses`: a response is kept in memory only until it has been requested that many times, and written to disk then. Responses that are requested once cost no disk write.
* `key { sort_query }` and Caddy placeholders in `key { template }`.

### Removed

* Storage backends and their options: `badger`, `etcd`, `nats`, `nuts`, `olric`, `otter`, `redis`, `simplefs`, `storers`. The cache is local to one Caddy instance.
* Surrogate keys, CDN purge propagation (`cdn`), ESI.
* Caching of methods other than `GET` (`allowed_http_verbs`, `key { disable_body }`).
* Options `api`, `cache_keys`, `headers`, `timeout`, `log_level`, `disable_coalescing`, `disable_surrogate_key`, `mapping_eviction_interval`, `key { hash }`.

A configuration that uses a removed option is refused with a message saying what to use instead.
