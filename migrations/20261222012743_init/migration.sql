CREATE TABLE `county` (
	`fips` text PRIMARY KEY,
	`state` text NOT NULL,
	`county` text NOT NULL,
	`script_county` text NOT NULL,
	`migrated_at` integer,
	`config_commit` text
);
--> statement-breakpoint
CREATE TABLE `datasets` (
	`dataset_id` text NOT NULL,
	`config_commit` text NOT NULL,
	`sources` text NOT NULL,
	`transforms` text NOT NULL,
	`completed_sources` text NOT NULL,
	`assembler` text,
	`status` text,
	`attempts` integer,
	`last_error` text,
	`snapshot_counts` text,
	`updated_at` integer,
	`completed_at` integer,
	`job` text,
	CONSTRAINT `datasets_pk` PRIMARY KEY(`dataset_id`, `config_commit`)
);
--> statement-breakpoint
CREATE TABLE `publications` (
	`work_id` text PRIMARY KEY,
	`slot_id` text NOT NULL,
	`publication_group` text NOT NULL,
	`config_commit` text NOT NULL,
	`listed_under` text NOT NULL,
	`position` integer NOT NULL,
	`dataset_id` text NOT NULL,
	`transform_id` text NOT NULL,
	`script_path` text NOT NULL,
	`script_sha256` text NOT NULL,
	`location` text NOT NULL,
	`sha256` text NOT NULL,
	`bytes` integer NOT NULL,
	`lineage` text NOT NULL,
	`owner` text NOT NULL,
	`generation` integer NOT NULL,
	`cli_version` text NOT NULL,
	`recorded_at` integer NOT NULL,
	`redone` integer DEFAULT false NOT NULL
);
--> statement-breakpoint
CREATE TABLE `records` (
	`archive_id` text PRIMARY KEY,
	`kind` text NOT NULL,
	`config_commit` text NOT NULL,
	`source_id` text,
	`dataset_id` text,
	`run_id` text NOT NULL,
	`record_index` integer,
	`record_key` text NOT NULL,
	`row` text,
	`location` text NOT NULL,
	`sha256` text NOT NULL,
	`bytes` integer NOT NULL,
	`registered_at` integer NOT NULL,
	`runs` integer DEFAULT 0 NOT NULL,
	`fetched_commit` text,
	`cleanup_phase` text,
	`cleanup_attempt` integer,
	`cleanup_already_missing` integer,
	`cleanup_error` text,
	`cleanup_retry_at` integer,
	`cleanup_updated_at` integer
);
--> statement-breakpoint
CREATE TABLE `redos` (
	`archive_id` text NOT NULL,
	`consumer_id` text NOT NULL,
	`status` text NOT NULL,
	`attempts` integer DEFAULT 0 NOT NULL,
	`unknown_attempts` integer,
	`reason` text,
	`last_error` text,
	`retry_attempt` integer,
	`next_retry_at` integer,
	`updated_at` integer NOT NULL,
	CONSTRAINT `redos_pk` PRIMARY KEY(`archive_id`, `consumer_id`)
);
--> statement-breakpoint
CREATE TABLE `requests` (
	`source_id` text NOT NULL,
	`config_commit` text NOT NULL,
	`run_id` text NOT NULL,
	`record_index` integer NOT NULL,
	`record_key` text NOT NULL,
	`row` text NOT NULL,
	`attempts` integer DEFAULT 0 NOT NULL,
	`next_retry_at` integer,
	`last_error` text,
	`archive_id` text,
	CONSTRAINT `requests_pk` PRIMARY KEY(`source_id`, `config_commit`, `run_id`, `record_index`)
);
--> statement-breakpoint
CREATE TABLE `sources` (
	`source_id` text NOT NULL,
	`config_commit` text NOT NULL,
	`progress` text NOT NULL,
	CONSTRAINT `sources_pk` PRIMARY KEY(`source_id`, `config_commit`)
);
--> statement-breakpoint
CREATE TABLE `steps` (
	`archive_id` text NOT NULL,
	`config_commit` text NOT NULL,
	`consumer_id` text NOT NULL,
	`kind` text NOT NULL,
	`dataset_id` text NOT NULL,
	`transform_id` text,
	`publication_group` text,
	`assembler` text,
	`status` text NOT NULL,
	`attempts` integer NOT NULL,
	`unknown_attempts` integer,
	`reason` text,
	`last_error` text,
	`retry_attempt` integer,
	`next_retry_at` integer,
	`reprocess_count` integer,
	`reprocessed_at` integer,
	`updated_at` integer NOT NULL,
	`completed_at` integer,
	`made_commit` text,
	CONSTRAINT `steps_pk` PRIMARY KEY(`archive_id`, `consumer_id`)
);
--> statement-breakpoint
CREATE UNIQUE INDEX `publications_order` ON `publications` (`publication_group`,`listed_under`,`position`);--> statement-breakpoint
CREATE INDEX `publications_slot` ON `publications` (`slot_id`);--> statement-breakpoint
CREATE INDEX `publications_redone` ON `publications` (`publication_group`,`listed_under`,`position`) WHERE "publications"."redone";--> statement-breakpoint
CREATE INDEX `records_source` ON `records` (`source_id`,`config_commit`,`record_key`);--> statement-breakpoint
CREATE INDEX `records_run` ON `records` (`source_id`,`config_commit`,`run_id`);--> statement-breakpoint
CREATE INDEX `records_delivery` ON `records` (`source_id`,`config_commit`,`registered_at`,`archive_id`);--> statement-breakpoint
CREATE INDEX `records_dataset` ON `records` (`dataset_id`,`config_commit`,`record_key`);--> statement-breakpoint
CREATE INDEX `records_cleanup` ON `records` (`cleanup_retry_at`) WHERE "records"."cleanup_phase" = 'deleting';--> statement-breakpoint
CREATE INDEX `redos_progress` ON `redos` (`consumer_id`,`status`,`next_retry_at`);--> statement-breakpoint
CREATE UNIQUE INDEX `requests_archive` ON `requests` (`archive_id`) WHERE "requests"."archive_id" IS NOT NULL;--> statement-breakpoint
CREATE UNIQUE INDEX `requests_catch_up` ON `requests` (`record_index`) WHERE "requests"."archive_id" IS NOT NULL;--> statement-breakpoint
CREATE INDEX `requests_next` ON `requests` (`source_id`,`config_commit`,`run_id`,`next_retry_at`,`record_index`);--> statement-breakpoint
CREATE INDEX `steps_progress` ON `steps` (`config_commit`,`consumer_id`,`status`,`next_retry_at`);