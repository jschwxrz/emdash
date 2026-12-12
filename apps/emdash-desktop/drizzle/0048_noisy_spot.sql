CREATE TABLE `orchestration_actions` (
	`caller_id` text NOT NULL,
	`client_request_id` text NOT NULL,
	`digest` text NOT NULL,
	`task_id` text NOT NULL,
	`state` text NOT NULL,
	`operation_id` text,
	`cancelled` integer,
	`created_at` integer NOT NULL,
	PRIMARY KEY(`caller_id`, `client_request_id`)
);
--> statement-breakpoint
DROP INDEX `idx_orchestration_active_target`;--> statement-breakpoint
ALTER TABLE `orchestration_watches` ADD `target_task_id` text;--> statement-breakpoint
ALTER TABLE `orchestration_watches` ADD `target_workspace_id` text;--> statement-breakpoint
ALTER TABLE `orchestration_watches` ADD `target_workspace_path` text;--> statement-breakpoint
CREATE UNIQUE INDEX `idx_orchestration_waiting_target` ON `orchestration_watches` (`target_id`) WHERE "orchestration_watches"."finished_at" is null and "orchestration_watches"."status" = 'waiting';--> statement-breakpoint
CREATE UNIQUE INDEX `idx_orchestration_active_target` ON `orchestration_watches` (`target_id`) WHERE "orchestration_watches"."finished_at" is null and "orchestration_watches"."status" <> 'waiting';