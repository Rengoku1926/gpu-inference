-- How many requests one replica serves at once. The router sends no more
-- than this and queues the rest, so it should match the engine's batch
-- limit: vLLM's max_num_seqs, Ollama's OLLAMA_NUM_PARALLEL.
ALTER TABLE models
  ADD COLUMN max_concurrency INT NOT NULL DEFAULT 8 CHECK (max_concurrency BETWEEN 1 AND 1024);
