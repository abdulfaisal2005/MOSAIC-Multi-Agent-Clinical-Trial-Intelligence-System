import json
import uuid
from datetime import datetime, timezone
from langchain_google_genai import GoogleGenerativeAIEmbeddings
import asyncpg
from config.settings import settings
from config.logging_config import setup_logging


logger = setup_logging(__name__)
# __name__ in this file = "memory.episodic_store"

class EpisodicStore:
    '''
     Stores and retrieves agent reasoning sessions as episodes.
    Each episode is one agent's reasoning session — what it
    investigated, what it found, and what it concluded.
    Episodes are embedded and stored so future sessions can
    search through past findings by meaning.
    '''
    def __init__(self):
        self._pool : asyncpg.Pool | None = None
        self._embeddings = GoogleGenerativeAIEmbeddings(
            model=settings.gemini_embedding_model,
            google_api_key=settings.gemini_api_key,
            output_dimensionality=1536,
        )
        logger.info("EpisodicStore initialised")

    async def _ensure_pool(self) -> None:

        if self._pool is not None:
            return

        self._pool = await asyncpg.create_pool(
            host = settings.db_host,
            port = int(settings.db_port),
            database = settings.db_name,
            user=settings.db_user,
            password = settings.db_password,
            min_size=1,
            max_size=5,
            inin = self._init_connection,
        )
        logger.info("EpisodicStore pool created")

    

    @staticmethod
    async def _init_connection(conn : asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "vector",
            encoder=lambda v : json.dumps(v),
            decoder=lambda v : json.loads(v),
            schema="public",
        )

    async def _embed(self,text:str) -> list[float]:
        vector = await self._embeddings.aembed_query(text)
        return vector

    async def save_episode(
            self,
            agent_name : str,
            content : str,
            nct_id : str,
            outcome : str,
    ) -> str:
        '''
        Saves one agent reasoning session as an episode in Cloud SQL.
        WHAT HAPPENS INSIDE THIS METHOD:
        1. Makes sure the database connection is open
        2. Generates a unique ID for this episode
        3. Converts the content to a 1536-number embedding
        4. Inserts all of this into the episodes table
        5. Returns the episode_id
        '''
        await self._ensure_pool()
        episode_id = str(uuid.uuid4())
        embedding = await self._embed(content)
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO episodes(
                    episode_id,
                    agent_name,
                    nct_id,
                    content,
                    outcome,
                    embedding,
                    created_at                
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7)                
                """,
                episode_id,  # $1
                agent_name, # $2
                nct_id, # $3
                content, # $4
                outcome,  # $5
                embedding, # $6
                datetime.now(timezone.utc),
            )

        logger.info(
            f"Episode saved | "
            f"agent={agent_name} | "
            f"nct_id={nct_id} | "
            f"outcome={outcome} | "
            f"episode_id={episode_id}"
        )
        return episode_id

    async def search_episode(
            self,
            query : str,
            agent_name : str | None = None,
            top_k : int =5,
            min_similarity : float = 0.5,
    ) -> list[dict]:
        '''
        Searches past episodes by semantic similarity to a query.
        WHAT HAPPENS INSIDE THIS METHOD:
        1. Makes sure the database connection is open
        2. Converts the query text to a 1536-number embedding
        3. Builds a SQL query with optional filters
        4. Uses pgvector's <=> operator to find similar episodes
        5. Returns the top_k most similar episodes as dictionaries
        '''
        await self._ensure_pool()        
        query_embedding = await self._embed(query)

        sql = """
            SELECT 
                episode_id,
                agent_name,
                nct_id,
                content,
                outcome,
                created_at,
                1 - (embedding <=> $1) AS similarity
                FROM episodes
                WHERE  1 - (embedding <=> $1) >= $2
        """
        params : list = [query_embedding,min_similarity]
        param_idx = 3
        if agent_name:
            sql += f" AND agent_name = ${param_idx}"
            params.append(agent_name)
            param_idx += 1

        sql += f"""
        ORDER BY embedding <=> $1
        LIMIT ${param_idx}
        """
        params.append(top_k)

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(sql,*params)
            episodes = [
                {
                    "episode_id" : row["episode_id"],
                    "agent_name" : row["agent_name"],
                    "nct_id" : row["nct_id"],
                    "content" : row["content"],
                    "outcome" : row["outcome"],
                    "similarity" : round(float(row["similarity"]),3),
                    "created_at" : str(row["created_at"])
                }
                for row in rows
            ]

        logger.info(
            f"Episode search complete | "
            f"query='{query[:50]}...' | "
            # query[:50] takes only the first 50 characters of the query.
            # Prevents extremely long queries from flooding the log.
            f"agent_filter={agent_name} | "
            f"results_found={len(episodes)}"
        )

        return episodes            


    async def get_recent_episodes(
            self,
            agent_name : str | None = None,
            limit : int =10,
    ) -> list[dict]:
        '''
        Returns the most recent episodes, newest first.
        Unlike search_episodes() which finds episodes by MEANING,
        this method finds episodes by TIME — just the most recent ones.
        '''
        await self._ensure_pool()
        if agent_name:
            sql = """
                SELECT episode_id , agent_name , nct_id,
                            content , outcome , created_at
                FROM episodes
                WHERE agent_name = $1
                ORDER BY created_at desc
                LIMIT $2    
            """
            params = [agent_name,limit]

        else :
            sql="""
                SELECT episode_id , agent_name , nct_id,
                            content , outcome , created_at
                FROM episodes
                ORDER BY created_at desc
                LIMIT $1                   
            """
            params=[limit]

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(sql,*params)


        return [
            {
                "episode_id": row["episode_id"],
                "agent_name": row["agent_name"],
                "nct_id":     row["nct_id"],
                "content":    row["content"],
                "outcome":    row["outcome"],
                "created_at": str(row["created_at"]),
            }
            for row in rows
        ]

    async def count_episodes(
            self,
            agent_name : str | None = None
    )->int:
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            if agent_name:
                count = await conn.fetchval(
                    "SELECT COUNT(*) FROM episodes WHERE agent_name = $1",
                    agent_name,
                )

            else :
                count = await conn.fetchval(
                    "SELECT COUNT(*) FROM episodes"
                )

        return count or 0

    async def close(self) -> None:
        if self._pool:
            await self._pool.close()
            self._pool = None
            logger.info("EpisodicStore pool closed")
        
