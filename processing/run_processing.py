import asyncio
from ingestion.document_parser import ParsedStudy
from ingestion.gcs_store import GCSStore
from processing.chunker import Chunker
from processing.embedder import Embedder
from processing.vector_store import VectorStore
from config.logging_config import setup_logging

# 2026-11-29 15:04:39 | INFO     | __main__ | Total chunks created: 145
# 2026-11-29 15:04:40 | INFO     | __main__ | Filtered chunks | total=145 | already_saved=100 | to_embed=45
# 2026-11-29 15:04:40 | INFO     | __main__ | Embedding missing chunks via GEMINI...
# 2026-11-29 15:04:40 | INFO     | processing.embedder | Starting embedding | total_chunks=45 | batch_size=50 | model=gemini-embedding-2
# 2026-11-29 15:04:40 | INFO     | processing.embedder | Embedding batch 1/1 | chunks_in_batch=45
# 2026-11-29 15:04:45 | INFO     | processing.embedder | Batch embedded successfully | chunks=45 | embedding_dims=1536
# 2026-11-29 15:04:45 | INFO     | processing.embedder | Embedding complete | total_embedded=45 | total_input=45 | skipped=0
# 2026-11-29 15:04:45 | INFO     | __main__ | Total chunks embedded: 45
# 2026-11-29 15:04:45 | INFO     | __main__ | Saving embedded chunks to Cloud SQL...
# 2026-11-29 15:04:50 | INFO     | processing.vector_store | Chunks batch processed | total_input=45
# 2026-11-29 15:04:50 | INFO     | __main__ | ============================================================
# 2026-11-29 15:04:50 | INFO     | __main__ | Processing complete
# 2026-11-29 15:04:50 | INFO     | __main__ | Studies processed : 143
# 2026-11-29 15:04:50 | INFO     | __main__ | Chunks created    : 145
# 2026-11-29 15:04:50 | INFO     | __main__ | Chunks embedded   : 45
# 2026-11-29 15:04:50 | INFO     | __main__ | Chunks stored     : 45
# 2026-11-29 15:04:50 | INFO     | __main__ | ============================================================
# 2026-11-29 15:04:51 | INFO     | processing.vector_store | Connection pool closed

logger = setup_logging(__name__)

GCS_CONCURRENCY_LIMIT = 20


async def _load_all_studies(gcs_store: GCSStore, nct_ids: list[str]) -> list[ParsedStudy]:
    """Loads parsed studies from GCS concurrently with a semaphore limit."""
    semaphore = asyncio.Semaphore(GCS_CONCURRENCY_LIMIT)

    async def _fetch_one(nct_id: str) -> ParsedStudy | None:
        async with semaphore:
            return await gcs_store.load_parsed_study(nct_id)

    results = await asyncio.gather(*(_fetch_one(nid) for nid in nct_ids))
    return [study for study in results if study is not None]


async def run_processing():
    """
    Runs the complete processing pipeline from start to finish.
    Reads cleaned studies from GCS, chunks them, embeds missing chunks via
    Gemini, and stores everything in Cloud SQL for agent search.
    """
    gcs_store = GCSStore()
    chunker = Chunker()
    embedder = Embedder()

    logger.info("Loading parsed studies from GCS...")
    nct_ids = await gcs_store.list_processed_studies()
    logger.info(f"Found {len(nct_ids)} studies in GCS")

    studies = await _load_all_studies(gcs_store, nct_ids)
    logger.info(f"Loaded {len(studies)} studies successfully")

    async with VectorStore() as vector_store:
        logger.info("Saving study metadata to Cloud SQL...")
        studies_payload = [
            {
                "nct_id":             study.nct_id,
                "title":              study.title,
                "sponsor":            study.sponsor,
                "phase":              study.phase,
                "status":             study.status,
                "conditions":         study.conditions,
                "interventions":      study.interventions,
                "primary_outcome":    study.primary_outcome,
                "secondary_outcomes": study.secondary_outcomes,
                "start_date":         study.start_date,
                "completion_date":    study.completion_date,
                "results_posted":     study.results_posted,
                "enrollment":         study.enrollment,
                "gcs_path":           f"processed/studies/{study.nct_id}.json",
            }
            for study in studies
        ]
        studies_saved = await vector_store.save_studies(studies_payload)

        logger.info(
            f"Studies saved to Cloud SQL | "
            f"saved={studies_saved} | "
            f"total={len(studies)}"
        )

        logger.info("Chunking studies...")
        all_chunks = chunker.chunk_studies(studies)
        logger.info(f"Total chunks created: {len(all_chunks)}")

        existing_keys = await vector_store.get_existing_chunk_keys()
        chunks_to_embed = [
            c for c in all_chunks
            if (c.nct_id, c.chunk_index, c.source) not in existing_keys
        ]

        logger.info(
            f"Filtered chunks | total={len(all_chunks)} | "
            f"already_saved={len(all_chunks) - len(chunks_to_embed)} | "
            f"to_embed={len(chunks_to_embed)}"
        )

        logger.info("Embedding missing chunks via GEMINI...")
        embedded_chunks = await embedder.embed_chunks(chunks_to_embed)
        logger.info(f"Total chunks embedded: {len(embedded_chunks)}")

        logger.info("Saving embedded chunks to Cloud SQL...")
        chunks_stored = await vector_store.save_embedded_chunks(embedded_chunks)

        logger.info("=" * 60)
        logger.info("Processing complete")
        logger.info(f"Studies processed : {len(studies)}")
        logger.info(f"Chunks created    : {len(all_chunks)}")
        logger.info(f"Chunks embedded   : {len(embedded_chunks)}")
        logger.info(f"Chunks stored     : {chunks_stored}")
        logger.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(run_processing())
