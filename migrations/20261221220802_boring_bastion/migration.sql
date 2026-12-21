ALTER TABLE `steps` ADD `config_commit` text NOT NULL;--> statement-breakpoint
DROP INDEX `steps_work`;--> statement-breakpoint
CREATE INDEX `records_cleanup` ON `records` (`cleanup_retry_at`) WHERE "records"."cleanup_phase" = 'deleting';--> statement-breakpoint
CREATE INDEX `steps_work` ON `steps` (`config_commit`,`consumer_id`,`status`,`next_retry_at`);