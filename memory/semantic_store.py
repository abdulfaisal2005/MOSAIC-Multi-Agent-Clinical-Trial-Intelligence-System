# EPISODIC vs PROCEDURAL vs SEMANTIC — THE FULL PICTURE:
#   Episodic   = WHAT happened in past sessions (case diary)
#                "I found missing results for NCT04788680 on March 15"
#
#   Procedural = HOW to reason — the rules (rulebook)
#                "Do not flag terminated trials as missing results"
#
#   Semantic   = FACTS about the world — accumulated knowledge (encyclopedia)
#                "Novo Nordisk: 47 studies, credibility 0.82, 2 broken promises"
#

import asyncpg
from typing import Any
from config.settings import settings
from config.logging_config import setup_logging

logger = setup_logging(__name__)
# __name__ here = "memory.semantic_store"

class SemanticStore:
    '''
    Manages the sponsor knowledge base — credibility profiles
    built up over time as MOSAIC analyses more studies.
    Each sponsor gets ONE profile row in the sponsor_profiles table.
    That row is updated (never replaced) every time new information
    about that sponsor is discovered during an analysis run.
    Think of it as a living document about each sponsor —
    it grows richer with every analysis, never starts from scratch.    
    '''    

    def __init__(self):
        self._pool : asyncpg.Pool | None = None
        logger.info("SemanticStore initialized")

    async def _ensure_pool(self) -> None:
        '''
        Creates the connection pool if it does not exist yet.
        Called at the start of every public method.
        Same pattern as EpisodicStore and ProceduralStore.        
        '''
        if self._pool is not None:
            return

        self._pool = await asyncpg.create_pool(
            host=settings.db_host,
            port=settings.db_port,
            database=settings.db_name,
            user=settings.db_user,
            password=settings.db_password,
            min_size=1,            
            max_size=5
        )

        logger.info("SemanticStore pool created")

    async def get_sponsor_profile(
            self,
            sponsor : str
    ) -> dict[str,Any] | None:
        '''
        Retrieves everything we know about a specific sponsor.        
        '''
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                    sponsor,
                    credibility_score,
                    total_studies,
                    results_posted,
                    results_missing,
                    broken_promises,
                    avg_delay_days,
                    last_updated
                FROM sponsor_profiles
                WHERE sponsor = $1                
                """,
                sponsor , # $1
            )

        if row is None:
            logger.info(
                f"No profile found for sponsor | sponsor={sponsor}"
            )
            return None

        return {
            "sponsor" : row["sponsor"],
            "credibility_score" : float(row["credibility_score"] or 0.0),
            "total_studies" : int(row["total_studies"] or 0),
            "results_posted" : int(row["results_posted"] or 0),
            "results_missing" : int(row["results_missing"] or 0),
            "broken_promises" : int(row["results_missing"] or 0),
            "avg_delay_days" : float(row["avg_delay_days"] or 0.0),
            "last_updated" : str(row["last_updated"]),
        }

    async def update_sponsor_knowledge(
            self,
            sponsor:str,
            results_posted : bool = False,
        # Did this sponsor post results for the study we just analysed?
        # True  → compliance count goes up, credibility improves
        # False → missing count goes up, credibility decreases
        # Default False — caller must explicitly pass True for compliance.            
            had_broken_promise : bool = False,
        # Did we detect outcome switching in the study we just analysed?
        # True  → broken promises count goes up, credibility decreases
        # False → no change to broken promises count
        # Default False — most studies do not have outcome switching.            
            delay_days : int = 0
    ) -> None:
        '''
        Updates a sponsor's profile with new information from one study        
        HOW THE CREDIBILITY SCORE IS RECALCULATED:
        After updating the counts, we recalculate credibility:
          compliance_rate = results_posted_count / total_studies
          promise_penalty = broken_promises * 0.1
          credibility = (compliance_rate * 0.7) - promise_penalty
          credibility = max(0.0, min(1.0, credibility))
          (clamped between 0.0 and 1.0 — cannot go negative or above 1)        
        '''                    

        await self._ensure_pool()
        async with self._pool.acquire() as conn:

            await conn.execute(
                """
                INSERT INTO sponsor_profiles (
                sponsor,
                credibility_score,
                total_studies,
                results_posted,
                results_missing,
                broken_promises,
                avg_delay_days,
                last_updated
                )
                VALUES ($1, 0.5, 1, $2, $3, $4, $5, NOW())
                ON CONFLICT (sponsor) DO UPDATE SET
                total_studies = sponsor_profiles.total_studies + 1,
                results_posted = sponsor_profiles.results_posted + $2,
                results_missing = sponsor_profiles.results_missing + $3,
                broken_promises = sponsor_profiles.broken_promises + $4,
                avg_delay_days = ((sponsor_profiles.avg_delay_days * sponsor_profiles.total_studies) + $5) / (sponsor_profiles.total_studies + 1),
                last_updated = NOW()
                """,
                sponsor , # $1
                int(results_posted), # $2,
                int (not results_posted) , # $3
                int(had_broken_promise), # $4
                float(delay_days),
            )

            await conn.execute(
                """
                UPDATE sponsor_profiles
                SET credibility_score = GREATEST(0.0,LEAST(1.0,(
                    CASE
                        WHEN total_studies = 0 THEN 0.5
                        ELSE (results_posted::float / total_studies) * 0.7
                    END
                ) - (broken_promises * 0.1)
                ))
                WHERE sponsor = $1
                """,
                sponsor , # $1
            )
        logger.info(
            f"Sponsor knowledge updated | "
            f"sponsor={sponsor} | "
            f"results_posted={results_posted} | "
            f"broken_promise={had_broken_promise} | "
            f"delay_days={delay_days}"
        )


    async def get_low_credibility_sponsor(
            self,
            threshold : float = 0.6,
            min_studies : int = 3,
    ) -> list[dict]:
        '''
        Returns all sponsors whose credibility is below the threshold.
        Used by:
        1. The Track Record agent — to quickly identify problematic sponsors
        2. The Pattern Finder agent — to check if a sponsor is a repeat offender
        3. The API endpoint GET /api/v1/sponsors — for analyst dashboards        
        '''
        await self._ensure_pool()

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT 
                    sponsor,
                    credibility_score,
                    total_studies,
                    results_posted,
                    results_missing,
                    broken_promises,
                    avg_delay_days,
                    last_updated
                FROM sponsor_profiles
                WHERE credibility_score < $1
                    AND total_studies >= $2
                ORDER BY credibility_score ASC                    
                """,
                threshold , # $1
                min_studies , # $2
            )

            sponsors = [
                {
                "sponsor":           row["sponsor"],
                "credibility_score": float(row["credibility_score"] or 0.0),
                "total_studies":     int(row["total_studies"] or 0),
                "results_posted":    int(row["results_posted"] or 0),
                "results_missing":   int(row["results_missing"] or 0),
                "broken_promises":   int(row["broken_promises"] or 0),
                "avg_delay_days":    float(row["avg_delay_days"] or 0.0),
                "last_updated":      str(row["last_updated"]),                    
                }
                for row in rows
            ]

            logger.info(
                f"Low credibility sponsors found | "
                f"count={len(sponsors)} | "
                f"threshold={threshold} | "
                f"min_studies={min_studies}"
            )

        return sponsors      


    async def get_all_sponsor_profiles(
            self,
            limit: int = 50,
    )  -> list[dict]    :
        '''
        Returns all sponsor profiles ordered by credibility.
        Used by the API for analytics dashboards — showing analysts
        the full picture of every sponsor we have knowledge about.        
        '''
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT 
                    sponsor,
                    credibility_score,
                    total_studies,
                    results_posted,
                    results_missing,
                    broken_promises,
                    avg_delay_days,
                    last_updated
                FROM sponsor_profiles
                ORDER BY credibility_score ASC
                LIMIT $1                    
                """,
                limit , # $1
            )

            return [
                {
                "sponsor":           row["sponsor"],
                "credibility_score": float(row["credibility_score"] or 0.0),
                "total_studies":     int(row["total_studies"] or 0),
                "results_posted":    int(row["results_posted"] or 0),
                "results_missing":   int(row["results_missing"] or 0),
                "broken_promises":   int(row["broken_promises"] or 0),
                "avg_delay_days":    float(row["avg_delay_days"] or 0.0),
                "last_updated":      str(row["last_updated"]),                    
                }
                for row in rows
            ]


    async def sponsor_exists(self,sponsor: str) -> bool:
        '''
        Checks if a sponsor profile already exists in the database.
        Used before creating a new profile — avoids duplicate entries.
        Also used by agents to decide whether to load a profile or
        note that "we have never seen this sponsor before.        
        '''                 
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            conut = await conn.fetchval(
                "SELECT COUNT(*) FROM sponsor_profiles WHERE sponsor = $1",
                sponsor # $1
            )

        return (conut or 0) > 0


    async def close(self) -> None:
        """
        Closes the connection pool gracefully.
        Call this when the application shuts down.
        """

        if self._pool:
            await self._pool.close()
            self._pool = None
            logger.info("SemanticStore pool closed")    