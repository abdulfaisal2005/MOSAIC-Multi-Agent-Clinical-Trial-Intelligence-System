from datetime import datetime
from typing import Any
from pydantic import BaseModel 
from config.logging_config import setup_logging
logger = setup_logging(__name__)

# schemas
# 2classes - define exactly what a study and paper inside the system looks like after cleaning

class ParsedStudy(BaseModel):
    nct_id: str
    title: str
    sponsor: str
    status: str
    conditions : list[str]
    interventions : list[str]
    primary_outcome : str
    secondary_outcomes : list[str]
    start_date : str
    completion_date : str
    results_posted : bool
    enrollment: int
    protocol_amendments : list[dict[str,Any]]
    raw_data : dict[str,Any]
    phase : str
    parsed_at : str


class ParsedPaper(BaseModel):
    pmid : str
    title : str
    abstract : str
    journal : str
    pub_date : str
    authors : list[str]
    nct_ids_referenced : list[str]
    source : str = "pubmed"
    word_count : int 
    parsed_at : str



#parser class
#messy raw data ----> clean ParsedStudy and ParsedPaper

class DocumentParser:
    '''
    raw API data into clean ParsedStudy and ParsedPaper
    '''
    def parse_study(self,raw:dict[str,Any]) ->ParsedStudy | None:
        '''
        cleans one raw clinical trial gov study record
        '''
        try:
            protocol =    raw.get("protocolSection",{})
            id_module          = protocol.get("identificationModule", {})
            status_module      = protocol.get("statusModule", {})
            sponsor_module     = protocol.get("sponsorCollaboratorsModule", {})
            conditions_module  = protocol.get("conditionsModule", {})
            design_module      = protocol.get("designModule", {})
            outcomes_module    = protocol.get("outcomesModule", {})
            interventions_mod  = protocol.get("armsInterventionsModule", {})
            results_section = raw.get("resultsSection",{})
            has_results = bool(results_section)
            #extract the nct_id first
            nct_id = id_module.get("nctId","")
            if not nct_id:
                logger.warning("Study is missing its NCT ID — skipping")
                return None

            #extract the title
            title = (
                id_module.get("officialTitle")
                or id_module.get("briefTitle")
                or ""
            )

            # extract the sponsor
            sponsor = (
                sponsor_module.get("leadSponsor",{}).get("name","Unknown Sponsor")
            )
            #extract the phase
            phase = design_module.get("phases",["NA"])
            phase = phase[0] if phase else "NA"
            #extract the status condition and interventions
            status = status_module.get("overallStatus","UNKNOWN")
            conditions = conditions_module.get("conditions",[])
            interventions = [
                i.get("name","")
                for i in interventions_mod.get("interventions",[])
                if i.get("name")
            ]
            # extract the primary_outcomes
            primary_outcomes_list = outcomes_module.get("primaryOutcomes",[])
            primary_outcome = (
                primary_outcomes_list[0].get("measure","")
                if primary_outcomes_list
                else ""
            )
            secondary_outcomes = [
                o.get("measure","")
                for o in outcomes_module.get("secondaryOutcomes",[])
                if o.get("measure")
            ]

            # extract dates
            start_date =(
                status_module.get("startDateStruct",{}).get("date","")
            )

            completion_date = (
                status_module.get("primaryCompletionDateStruct",{})
                .get("date","")
                or status_module.get("completionDateStruct",{}).get("date",{})
            )

            #extract enrollment number
            enrollment_info = design_module.get("enrollmentInfo",{})
            enrollment = enrollment_info.get("count",0)
            try :
                enrollment = int(enrollment)                
            except (ValueError,TypeError):
                enrollment = 0

            #extract protocol ammendments
            annotations = raw.get("annotationSection",{})
            amendment_module = annotations.get("annotationModule",{})
            amendments = amendment_module.get("unpostedAnnotation",{})
            protocol_amendments =[]
            if amendments:
                protocol_amendments =[
                    {
                        "date" : amendments.get("unpostedResponsibleParty",{}),
                        "description" : str(amendments)
                    }
                ]

            return ParsedStudy (
                 nct_id=nct_id,
                title=title,
                sponsor=sponsor,
                phase=phase,
                status=status,
                conditions=conditions,
                interventions=interventions,
                primary_outcome=primary_outcome,
                secondary_outcomes=secondary_outcomes,
                start_date=start_date,
                completion_date=completion_date,
                results_posted=has_results,
                enrollment=enrollment,
                protocol_amendments=protocol_amendments,
                raw_data=raw,
                parsed_at=datetime.utcnow().isoformat(),
            )
        except Exception as e:
            nct_id = raw.get("protocolSection",{}).get(
                "identificationModule",{}).get("nctId","UNKNOWN")
            logger.error(  f"Failed to parse study | nct_id={nct_id} | error={e}")
            return None

    # parse many studies at once
    def parse_studies(self,raw_studies:list[dict[str,Any]]) -> list[ParsedStudy]:
        '''
        Parses the whole list of raw studies in one call
        '''
        parsed =[]
        failed=0
        for raw in raw_studies:
            study = self.parse_study(raw)
            if study:
                parsed.append(study)
            else:
                failed += 1
        logger.info(
            f"Parsed studies | "
            f"success={len(parsed)} | "
            f"failed={failed} | "
            f"total={len(raw_studies)}"
        )

        return parsed

    def parse_paper(self, raw: dict[str, Any]) -> ParsedPaper | None:
        """
        Cleans one raw PubMed paper record.

        PubMed papers are simpler than studies — the pubmed_client.py
        file already flattened the XML into a reasonably clean dict.
        This method does the final cleanup and builds the typed object.
        """

        try:
            abstract = raw.get("abstract", "")
            word_count = len(abstract.split()) if abstract else 0

            return ParsedPaper(
                pmid=raw.get("pmid", ""),
                title=raw.get("title", ""),
                abstract=abstract,
                journal=raw.get("journal", ""),
                pub_date=raw.get("pub_date", ""),
                authors=raw.get("authors", []),
                nct_ids_referenced=raw.get("nct_ids_referenced", []),
                source="pubmed",
                word_count=word_count,
                parsed_at=datetime.utcnow().isoformat(),
            )

        except Exception as e:
            logger.error(
                f"Failed to parse paper | "
                f"pmid={raw.get('pmid', 'UNKNOWN')} | "
                f"error={e}"
            )
            return None

    # ── PARSE MANY PAPERS AT ONCE ──────────────────────────────

    def parse_papers(
        self,
        raw_papers: list[dict[str, Any]],
    ) -> list[ParsedPaper]:
        """
        Parses a whole list of raw papers in one call.
        Same pattern as parse_studies — failures are skipped, not fatal.
        """

        parsed = []
        failed = 0

        for raw in raw_papers:
            paper = self.parse_paper(raw)
            if paper:
                parsed.append(paper)
            else:
                failed += 1

        logger.info(
            f"Parsed papers | "
            f"success={len(parsed)} | "
            f"failed={failed} | "
            f"total={len(raw_papers)}"
        )

        return parsed       




