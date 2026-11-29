import asyncpg
import json
from typing import Any
from processing.embedder import EmbeddedChunk
from config.settings import settings
from config.logging_config import setup_logging

logger = setup_logging(__name__)

POOL_MIN_SIZE = 2
POOL_MAX_SIZE = 10
TOK_K_DEFAULT = 5

class VectorStore :
    '''
        Saves EmbeddedChunks to Cloud SQL and enables semantic search
    over them using pgvector's cosine similarity operator.
    '''
    def __init__(self):
        self._pool : asyncpg.Pool | None = None


    async def __aenter__(self) -> "VectorStore":
        await self.init()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    async def init(self):
        '''
                Creates the asyncpg connection pool and registers the
        pgvector codec so Python can read and write VECTOR columns.
        '''
        logger.info(
            f"Connecting to Cloud SQL | "
            f"host={settings.db_host} | "
            f"database={settings.db_name}"
        )

        self._pool = await asyncpg.create_pool(
            host=settings.db_host,
            port = int(settings.db_port),
            database=settings.db_name,
            user=settings.db_user,
            password = settings.db_password,
            min_size=POOL_MIN_SIZE,
            max_size=POOL_MAX_SIZE,
            init=self._init_connection,
        )
        logger.info("Connection pool created successfully")

    async def _init_connection(self,conn : asyncpg.Connection) -> None:
        '''
        Runs automatically on every new database connection.
        '''                         
        await conn.set_type_codec(
            "vector",
            encoder=lambda v:json.dumps(v),
            decoder=lambda v:json.loads(v),
            schema="public",
            format="text",
        )

    async def close(self) -> None:
        '''
         Gracefully closes all database connections in the pool.
        Always call this when you are done with the VectorStore.
        Leaving connections open wastes Cloud SQL resources.
        '''
        if self._pool:
            await self._pool.close()
            logger.info("Connection pool closed")


    async def save_embedded_chunks(
        self,
        chunks: list[EmbeddedChunk],
    ) -> int:
        """
        Saves a list of EmbeddedChunks into the chunks table in a single batch.
        Skips any chunk whose (nct_id, chunk_index, source) already exists.
        """
        if not chunks:
            logger.warning("save_embedded_chunks called with empty list")
            return 0

        records = [
            (
                chunk.nct_id,
                chunk.chunk_text,
                chunk.embedding,
                chunk.chunk_index,
                chunk.source,
            )
            for chunk in chunks
        ]

        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await conn.executemany(
                        """
                        INSERT INTO chunks
                            (nct_id, chunk_text, embedding, chunk_index, source)
                        VALUES
                            ($1, $2, $3, $4, $5)
                        ON CONFLICT (nct_id, chunk_index, source) DO NOTHING
                        """,
                        records,
                    )

            logger.info(
                f"Chunks batch processed | "
                f"total_input={len(chunks)}"
            )
            return len(chunks)

        except Exception as e:
            logger.error(
                f"Failed to save chunk batch | "
                f"batch_size={len(chunks)} | "
                f"error={e}"
            )
            return 0


    async def save_studies(
        self,
        studies_data: list[dict[str, Any]],
    ) -> int:
        """
        Bulk upserts study records into the studies table in a single round-trip.
        """
        if not studies_data:
            return 0

        records = [
            (
                s.get("nct_id"),                   # $1
                s.get("title"),                    # $2
                s.get("sponsor"),                  # $3
                s.get("phase"),                    # $4
                s.get("status"),                   # $5
                s.get("conditions") or [],         # $6
                s.get("interventions") or [],      # $7
                s.get("primary_outcome"),          # $8
                s.get("secondary_outcomes") or [], # $9
                s.get("start_date"),               # $10
                s.get("completion_date"),          # $11
                s.get("results_posted"),           # $12
                s.get("enrollment"),               # $13
                s.get("gcs_path"),                 # $14
            )
            for s in studies_data
        ]

        async with self._pool.acquire() as conn:
            await conn.executemany(
                """
                INSERT INTO studies
                    (nct_id, title, sponsor, phase, status,
                     conditions, interventions, primary_outcome,
                     secondary_outcomes, start_date, completion_date,
                     results_posted, enrollment, gcs_path)
                VALUES
                    ($1, $2, $3, $4, $5,
                     $6, $7, $8,
                     $9, $10, $11,
                     $12, $13, $14)
                ON CONFLICT (nct_id) DO UPDATE SET
                    title              = EXCLUDED.title,
                    sponsor            = EXCLUDED.sponsor,
                    phase              = EXCLUDED.phase,
                    status             = EXCLUDED.status,
                    conditions         = EXCLUDED.conditions,
                    interventions      = EXCLUDED.interventions,
                    primary_outcome    = EXCLUDED.primary_outcome,
                    secondary_outcomes = EXCLUDED.secondary_outcomes,
                    start_date         = EXCLUDED.start_date,
                    completion_date    = EXCLUDED.completion_date,
                    results_posted     = EXCLUDED.results_posted,
                    enrollment         = EXCLUDED.enrollment,
                    gcs_path           = EXCLUDED.gcs_path
                """,
                records,
            )

        logger.info(f"Bulk upserted studies | count={len(records)}")
        return len(records)



    async def search(
            self,
            query_embedding : list[float],
            top_k : int = TOK_K_DEFAULT,
            source_filter : str | None = None,
            nct_id_filter : str | None = None,
    ) -> list[dict[str,Any]]:
        '''
        Finds the most semantically similar chunks to a query embedding.
        '''
        conditions = []
        params : list[Any] = [query_embedding]
        param_count = 1

        if source_filter:
            param_count += 1
            conditions.append(f"source = ${param_count}")
            params.append(source_filter)

        if nct_id_filter:
            param_count += 1
            conditions.append(f"nct_id = ${param_count}")
            params.append(nct_id_filter)

        where_clause = ""
        if conditions:
            where_clause = "WHERE " + " AND ".join(conditions)

        param_count += 1
        params.append(top_k)
        query = f"""
            SELECT
                nct_id,
                chunk_text,
                chunk_index,
                source,
                embedding <=> $1 AS distance
            FROM chunks
            {where_clause}
            ORDER BY distance ASC
            LIMIT ${param_count}
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query,*params)

        results = [dict(row) for row in rows]
        logger.info(
            f"Semantic search complete | "
            f"results_found={len(results)} | "
            f"top_k={top_k} | "
            f"source_filter={source_filter} | "
            f"nct_id_filter={nct_id_filter}"
        )

        return results

    async def get_chunk_count(self) -> int:
        '''
        Returns the total number of chunks currently in the database.
        Used by run_processing.py to report progress after saving.
        '''                    
        async with self._pool.acquire() as conn:
            result = await conn.fetchval("SELECT COUNT(*) FROM chunks")
            # fetchval() returns a single value — perfect for COUNT(*).
            # No need to navigate rows and columns like with fetch().

        logger.info(f"Total chunks in database: {result}")
        return result


    async def study_exists(self,nct_id:str)         -> bool:
        '''
          Checks if a study already has chunks saved in the database.
        '''
        async with self._pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM chunks WHERE nct_id = $1",
                nct_id,
            )

        exists = count > 0
        # If count is 0 → no chunks → study not processed yet.
        # If count > 0 → chunks exist → study already processed.

        return exists     

    async def get_existing_chunk_keys(self) -> set[tuple[str, int, str]]:
        """
        Fetches all (nct_id, chunk_index, source) keys already in the chunks table
        so we skip re-embedding chunks that are already stored.
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT nct_id, chunk_index, source FROM chunks"
            )
        return {(row["nct_id"], row["chunk_index"], row["source"]) for row in rows}

