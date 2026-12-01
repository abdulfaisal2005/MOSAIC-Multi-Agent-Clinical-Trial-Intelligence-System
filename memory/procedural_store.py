# EPISODIC vs PROCEDURAL — WHAT IS THE DIFFERENCE?
#   Episodic memory  = WHAT happened in past sessions
#                      "I found missing results for NCT04788680"
#                      Like a diary — records of past events.
#
#   Procedural memory = HOW to reason — the rules themselves
#                       "When a trial was terminated early,
#                        missing results are expected — not a violation"
#                       Like a rulebook — guidelines for behaviour.


import asyncpg
import json
from datetime import datetime
from config.settings import settings
from config.logging_config import setup_logging

logger = setup_logging(__name__)
# __name__ here = "memory.procedural_store"

DEFAULT_RULES = {
    # Each key is an agent name.
    # Each value is a LIST of rule strings for that agent.
    # These strings are plain English — the agent reads them directly
    # as part of its system prompt before it starts reasoning.

    "missing_results_agent": [
        "Flag a study as missing results ONLY if status is COMPLETED "
        "and results_posted is False and more than 12 months have "
        "passed since the completion date.",
        # WHY 12 MONTHS?
        # By US law (FDAAA 801), sponsors must post results within
        # 12 months of the primary completion date. We do not flag
        # studies that have not yet hit this deadline.

        "Do NOT flag studies with status TERMINATED as missing results. "
        "Terminated trials are not legally required to post results "
        "in all circumstances — termination often means the study "
        "was stopped early and has incomplete data.",
        # This rule prevents a common false positive —
        # terminated trials look like they have missing results
        # but they are often exempt from the posting requirement.

        "If enrollment was zero or very low (under 10 participants), "
        "note this in the signal but reduce confidence to 0.5. "
        "A study that never really started may not have reportable results.",

        "Always check the sponsor's track record before assigning "
        "a confidence score. A first-time missing result from a "
        "historically compliant sponsor warrants lower confidence "
        "than the same finding from a repeat offender.",
    ],

    "broken_promises_agent": [
        "Flag outcome switching ONLY when the PRIMARY outcome changes "
        "after enrollment has begun. Changes to secondary outcomes "
        "are less concerning and should not trigger a HIGH confidence signal.",
        # The primary outcome is what the study was designed to measure.
        # Changing it after the study starts is the red flag.
        # Changing secondary outcomes is far more common and acceptable.

        "A change in outcome MEASUREMENT METHOD (how it is measured) "
        "is different from a change in the outcome itself. "
        "Method changes may be legitimate protocol improvements — "
        "flag them at MEDIUM confidence, not HIGH.",

        "If a protocol amendment was filed BEFORE enrollment began, "
        "the outcome change is less suspicious — the study had not "
        "yet collected data that could have influenced the change. "
        "Assign MEDIUM confidence in this case.",

        "Always note the date of the change relative to the "
        "enrollment start date — this timing is the most important "
        "factor in assessing whether outcome switching is intentional.",
    ],

    "track_record_agent": [
        "A credibility score below 0.6 should trigger a LOW_CREDIBILITY "
        "signal. Between 0.6 and 0.75 is concerning but not alarming — "
        "note it in the analysis but do not generate a signal.",

        "Weight recent behaviour more heavily than old behaviour. "
        "A sponsor with 5 violations in the last 2 years is more "
        "concerning than one with 10 violations spread over 20 years.",

        "If a sponsor has fewer than 3 studies in our database, "
        "reduce confidence to 0.5. We do not have enough data to "
        "make a reliable judgment about their track record.",

        "Always distinguish between a sponsor's PRIMARY studies "
        "(where they are the lead sponsor) and COLLABORATIVE studies "
        "(where they are a secondary party). Hold them more accountable "
        "for their primary studies.",
    ],

    "pattern_finder_agent": [
        "A cross-study pattern requires at least 3 studies to be "
        "meaningful. Two studies with similar issues may be coincidence. "
        "Three or more is a pattern worth flagging.",

        "When multiple companies are testing the same drug for the "
        "same condition, check whether any of them have hidden "
        "negative results from previous studies in our database.",

        "A drug that failed Phase 2 for condition A but is being "
        "retried in Phase 2 for condition B is worth flagging — "
        "especially if the mechanism of action is the same.",

        "Patterns across the same SPONSOR are more actionable than "
        "patterns across different sponsors. Same-sponsor patterns "
        "suggest systemic issues, not coincidence.",
    ],

    "side_effect_agent": [
        "A safety discrepancy between the official filing and a "
        "published paper is only meaningful if the paper was published "
        "AFTER the trial completed — not during it.",

        "Look specifically for cases where the filing says "
        "'no serious adverse events' but published papers mention "
        "hospitalisations, discontinuations, or deaths. "
        "This is the highest-priority safety signal.",

        "If the discrepancy is minor (e.g. different terminology "
        "for the same event), assign LOW confidence. "
        "If the discrepancy involves severity (mild vs serious), "
        "assign HIGH confidence.",

        "Always note whether the paper's authors are the same as "
        "the trial's investigators. Independent authors are more "
        "credible than sponsor-employed investigators.",
    ],

    "timeline_agent": [
        "Flag a delay ONLY if it exceeds 180 days beyond the "
        "stated completion date AND no amendment was filed explaining "
        "the extension. A silent delay is more suspicious than "
        "a disclosed one.",

        "COVID-19 is a legitimate reason for delays between "
        "March 2020 and December 2022. Do not flag delays in this "
        "period as suspicious without additional evidence.",

        "A study that is recruiting past its stated completion date "
        "may simply have underestimated enrollment time — this is "
        "common and not inherently suspicious. Focus on COMPLETED "
        "studies that are past their results posting deadline.",

        "Always compare the actual completion date against BOTH "
        "the original completion date AND any amended completion "
        "dates. Use the most recent amendment as the baseline.",
    ],
}

class ProceduralStore:
    '''
    Stores and retrieves agent reasoning rules (procedures).
    Each agent has its own set of procedures — rules that guide
    how it reasons about clinical trial data. Procedures come
    in two types:
      1. DEFAULT — built-in rules the agent always starts with
      2. LEARNED — rules added when a human reviewer corrects the agent        
    '''

    def __init__(self):
        self._pool : asyncpg.Pool | None = None
        logger.info("ProceduralStore initialized")

    async def _ensure_pool(self) -> None:
        if self._pool is not None:
            return

        self._pool = await asyncpg.create_pool(
            host = settings.db_host,
            port = int(settings.db_port),
            database=settings.db_name,
            user=settings.db_user,
            password=settings.db_password,
            min_size=1,
            max_size=3,            
        )
        logger.info("ProceduralStore Pool Initialized")

    async def initialise_default(self) -> None:
        '''
        Inserts the DEFAULT_RULES into the procedures table.
        WHEN IS THIS CALLED?
        Once — when MOSAIC starts up for the very first time.
        After that, the rules are already in the database and
        this method safely skips any that already exist
        (using ON CONFLICT DO NOTHING).
        WHY NOT HARDCODE RULES IN THE AGENT?
        Because we want rules to be:
        1. Stored in the database — persistent across runs
        2. Updateable — humans can add new learned rules
        3. Visible — the API can return current rules on demand
        4. Auditable — we can see how rules changed over time        
        '''
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            for agent_name , rules in DEFAULT_RULES.items():
                for rule_text in rules:
                    await conn.execute(
                        """
                        INSERT INTO procedures (
                            agent_name,
                            rule_text,
                            rule_type,
                            source
                            )
                            VALUES ($1 ,$2,$3,$4)
                            ON CONFILCT DO NOTHING
                        """,
                        agent_name , # 1$
                        rule_text , # $2
                        "default" , # $3
                        "default" , # $4
                    )
        logger.info(
            f"Default procedures initialised | "
            f"agents={list(DEFAULT_RULES.keys())}"
        )


    async def get_procedures(
            self,
            agent_name : str,
    ) -> list[str]             :
        '''
        Returns ALL reasoning rules for a specific agent.
        This is called at the VERY START of every agent session —
        before the agent does any analysis. The agent reads these
        rules and incorporates them into its system prompt so that
        gemini-4-hydorgen reasons according to them.        
        '''
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELCT rule_text
                FROM procedures
                WHERE agent_name = $1
                ORDER BY created_at ASC
                """,
                agent_name # $1
            )

        rules = [row["rule_text"] for row in rows]
        logger.info(
            f"Procedures loaded | "
            f"agent={agent_name} | "
            f"rules_count={len(rules)}"
        )

        return rules

    async def update_from_feedback(
            self,
            agent_name : str,
            rejection_reason : str,
    ) -> str:
        '''
        Adds a new learned reasoning rule from a human rejection.
        THIS IS THE LEARNING LOOP IN ACTION.
        When a human reviewer rejects an agent's signal, they explain
        why it was wrong. That explanation is passed to this method.
        This method saves it as a new rule in the procedures table.
        From this point forward, every time this agent runs, it will:
        1. Load its procedures (including this new rule)
        2. Apply the new rule during its reasoning
        3. Avoid making the same mistake again        
        '''
        await self._ensure_pool()
        async with self._pool.acquire() as conn:
            procedure_id = await conn.fetchval(
                """
                INSERT INTO procedures (
                    agent_name,
                    rule_text,
                    rule_type,
                    source
                )
                VALUES ($1,$2,$3,$4)
                RETURNING procedure_id
                """,
                agent_name , # $1
                rejection_reason , # $2
                "learned" , # $3
                "hitl_rejection" , # $4
            )

        logger.info(
            f"Procedure learned from feedback | "
            f"agent={agent_name} | "
            f"rule_preview='{rejection_reason[:80]}...' | "
            f"procedure_id={procedure_id}"
            # rejection_reason[:80] takes only the first 80 characters.
            # Prevents very long rejection reasons from flooding the log.
            # "..." visually indicates the text continues beyond 80 chars.
        )
        return str(procedure_id)

    async def get_all_procedures_for_api(
            self,
            agent_name : str,
    ) -> list[dict]:
        '''
        Returns all procedures for an agent WITH full metadata.
        Unlike get_procedures() which just returns rule text strings,
        this method returns the full procedure record including
        the rule type, source, and timestamps.        
        '''

        await self._ensure_pool()

        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT 
                    procedure_id,
                    agent_name,
                    rule_text,
                    rule_type,
                    source,
                    created_at
                FROM procedures
                WHERE agent_name = $1
                ORDER BY created_at ASC
                """,
                agent_name,                    
            )

        return [
            {
                "procedure_id": str(row["procedure_id"]),
                "agent_name":   row["agent_name"],
                "rule_text":    row["rule_text"],
                "rule_type":    row["rule_type"],
                "source":       row["source"],
                "created_at":   str(row["created_at"]),
            }
            for row in rows
        ]

    async def close(self) -> None:
        if self._pool:
            await self._pool.close()            
            self._pool = None
            logger.info("ProceduralStore pool closed")


        
                    