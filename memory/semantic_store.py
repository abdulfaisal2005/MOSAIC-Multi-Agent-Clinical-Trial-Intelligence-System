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
from datetime import datetime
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
                sponsor , #$1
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
