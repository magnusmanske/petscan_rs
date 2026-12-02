-- PetScan's PSID store.
--
-- `query_hash` is MD5(querystring), used only as a compact lookup key. The
-- full string is compared on lookup, so a hash collision cannot return a
-- different query.
--
-- `query_data` is COMPRESS(querystring). `COALESCE(UNCOMPRESS(query_data),
-- query_data)` also reads uncompressed rows, which makes a partially migrated
-- table safe to serve.
--
-- The `query_hash` index is deliberately non-unique: historical duplicate
-- query strings have distinct PSIDs, and all of them must keep resolving. The
-- application returns the oldest matching id.
--
-- `created` stays a string because rows written before February 2020 used the
-- format `YYYY-MM-DD- HH:MM:SS` (an extra `- `); see commit 913c4f4.
CREATE TABLE IF NOT EXISTS `query` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `query_hash` BINARY(16) NOT NULL,
  `query_data` LONGBLOB NOT NULL,
  `created` VARCHAR(100) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `query_hash` (`query_hash`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
