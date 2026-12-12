CREATE TABLE `orchestration_deliveries` (
	`id` text PRIMARY KEY NOT NULL,
	`root_id` text NOT NULL,
	`conversation_id` text NOT NULL,
	`generation` text NOT NULL,
	`caller_prompt_id` text NOT NULL,
	`body` text NOT NULL,
	`status` text NOT NULL,
	`created_at` integer NOT NULL,
	FOREIGN KEY (`root_id`) REFERENCES `orchestration_roots`(`id`) ON UPDATE no action ON DELETE no action
);
--> statement-breakpoint
CREATE INDEX `idx_orchestration_deliveries_status` ON `orchestration_deliveries` (`status`,`created_at`);--> statement-breakpoint
CREATE TABLE `orchestration_inbox` (
	`prompt_id` text PRIMARY KEY NOT NULL,
	`conversation_id` text NOT NULL,
	`generation` text NOT NULL,
	`claimed_at` integer NOT NULL,
	`accepted_at` integer
);
--> statement-breakpoint
CREATE TABLE `orchestration_roots` (
	`id` text PRIMARY KEY NOT NULL,
	`conversation_id` text NOT NULL,
	`generation` text NOT NULL,
	`project_id` text NOT NULL,
	`task_id` text NOT NULL,
	`workspace_id` text NOT NULL,
	`workspace_path` text NOT NULL,
	`provider` text NOT NULL,
	`mode` text NOT NULL,
	`launches` integer DEFAULT 0 NOT NULL,
	`wakes` integer DEFAULT 0 NOT NULL,
	`deadline` integer NOT NULL,
	`closed` integer DEFAULT false NOT NULL
);
--> statement-breakpoint
CREATE TABLE `orchestration_watches` (
	`id` text PRIMARY KEY NOT NULL,
	`root_id` text NOT NULL,
	`parent_id` text,
	`client_request_id` text NOT NULL,
	`digest` text NOT NULL,
	`caller_id` text NOT NULL,
	`caller_prompt_id` text NOT NULL,
	`caller_generation` text NOT NULL,
	`caller_turn_id` text NOT NULL,
	`caller_provider` text NOT NULL,
	`caller_mode` text NOT NULL,
	`depth` integer NOT NULL,
	`target_id` text NOT NULL,
	`prompt_id` text NOT NULL,
	`target_generation` text,
	`target_turn_id` text,
	`transcript_turn_id` text,
	`provider` text NOT NULL,
	`mode` text NOT NULL,
	`status` text NOT NULL,
	`result` text,
	`notify` integer NOT NULL,
	`delivery_id` text,
	`created_at` integer NOT NULL,
	`finished_at` integer,
	FOREIGN KEY (`root_id`) REFERENCES `orchestration_roots`(`id`) ON UPDATE no action ON DELETE no action,
	FOREIGN KEY (`delivery_id`) REFERENCES `orchestration_deliveries`(`id`) ON UPDATE no action ON DELETE no action
);
--> statement-breakpoint
CREATE UNIQUE INDEX `orchestration_watches_prompt_id_unique` ON `orchestration_watches` (`prompt_id`);--> statement-breakpoint
CREATE UNIQUE INDEX `idx_orchestration_request` ON `orchestration_watches` (`caller_id`,`client_request_id`);--> statement-breakpoint
CREATE UNIQUE INDEX `idx_orchestration_active_target` ON `orchestration_watches` (`target_id`) WHERE "orchestration_watches"."finished_at" is null;--> statement-breakpoint
CREATE INDEX `idx_orchestration_caller` ON `orchestration_watches` (`caller_id`,`finished_at`);--> statement-breakpoint
CREATE INDEX `idx_orchestration_pending` ON `orchestration_watches` (`notify`,`delivery_id`,`finished_at`);--> statement-breakpoint
ALTER TABLE `tasks` ADD `parent_task_id` text;--> statement-breakpoint
CREATE INDEX `idx_tasks_parent_task_id` ON `tasks` (`parent_task_id`);