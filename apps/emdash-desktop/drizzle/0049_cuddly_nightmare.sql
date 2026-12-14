ALTER TABLE `orchestration_roots` ADD `host_ref` text DEFAULT 'local:local' NOT NULL;--> statement-breakpoint
ALTER TABLE `orchestration_watches` ADD `target_project_id` text;--> statement-breakpoint
ALTER TABLE `orchestration_watches` ADD `target_host_ref` text DEFAULT 'local:local' NOT NULL;