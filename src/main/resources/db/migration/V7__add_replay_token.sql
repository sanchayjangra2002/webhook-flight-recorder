ALTER TABLE delivery_jobs
    ADD COLUMN replay_token UUID;

ALTER TABLE delivery_jobs
    ADD CONSTRAINT uq_delivery_jobs_replay_token
    UNIQUE (replay_token);