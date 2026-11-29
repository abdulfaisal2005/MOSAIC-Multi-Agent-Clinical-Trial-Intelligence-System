from dataclasses import dataclass
from typing import Any
from ingestion.document_parser import ParsedStudy , ParsedPaper
from config.logging_config import setup_logging
logger = setup_logging(__name__)

CHUNK_SIZE = 500
OVERLAP_SIZE = 50

#text chunk DATACLASS
#every chunk produced by the CHunker is represented as a TextChunk object
@dataclass
class TextChunk:
    '''
     One chunk of text from a study or paper, ready to be embedded.
    '''
    chunk_id : str
    nct_id : str
    chunk_text : str
    chunk_index : int
    source : str
    word_count : int

# chunker class
class Chunker:
     """
    Splits study and paper documents into overlapping text chunks.

    Usage:
        chunker = Chunker()
        chunks = chunker.chunk_study(parsed_study)
        chunks = chunker.chunk_paper(parsed_paper)
    """
     #chunk one study
     def chunk_study(self,parsed_study : ParsedStudy) -> list[TextChunk]:
        """
        Takes one ParsedStudy and produces a list of TextChunks.
        """
        full_text = self._build_study_text(parsed_study)
        chunks = self._split_into_chunks(text=full_text,
                                nct_id = parsed_study.nct_id,
                                source="study")
        logger.info(
        f"Chunked study | "
        f"nct_id={parsed_study.nct_id} | "
        f"chunks_produced={len(chunks)}"
        )
        return chunks          

    #chunk one paper
     def chunk_paper(self,parsed_paper : ParsedPaper) -> list[TextChunk]:
        '''
        Takes one ParsedPaper and produces a list of TextChunks.
        '''
        full_text = self._build_paper_text(parsed_paper)
        chunks = self._split_into_chunks(text=full_text,
                                         nct_id=parsed_paper.pmid,
                                         source="paper")
        logger.info(
            f"Chunked paper | "
            f"pmid={parsed_paper.pmid} | "
            f"chunks_produced={len(chunks)}"
        )        
        return chunks
        
     def  chunk_studies(self,studies:list[ParsedStudy]) -> list[TextChunk]:
         '''
         Chunks a whole list of studies in one call.
         Returns ALL chunks from ALL studies as one flat list.
         '''
         all_chunks : list[TextChunk] = []
         for study in studies:
             chunks = self.chunk_study(parsed_study=study)
             all_chunks.extend(chunks)

         logger.info(
            f"Chunked all studies | "
            f"studies={len(studies)} | "
            f"total_chunks={len(all_chunks)}"
        )

         return all_chunks        

     def chunk_papers(self,papers:list[ParsedPaper]) -> list[TextChunk]:
        '''
        Chunks a whole list of papers in one call.
        Same pattern as chunk_studies — returns one flat list.
        '''
        all_chunks: list[TextChunk] = []
        for paper in papers:
            chunks = self.chunk_paper(paper)
            all_chunks.extend(chunks)

        logger.info(
            f"Chunked all papers | "
            f"papers={len(papers)} | "
            f"total_chunks={len(all_chunks)}"
        )

        return all_chunks

     #build study text
     def _build_study_text(self,study: ParsedStudy) -> str:
         '''
         Combines all a study's fields into one labelled text block.
         '''
         sections = []            
         sections.append(f"NCT ID : {study.nct_id}") 
         sections.append(f"TITLE : {study.title}")
         sections.append(f"SPONSOR : {study.sponsor}")
         sections.append(f"PHASE : {study.phase}")
         sections.append(f"STATUS: {study.status}")
         if study.conditions:
             sections.append(f"CONDITIONS: {', '.join(study.conditions)}")

         if study.interventions:
             sections.append(f"INTERVENTIONS: {', '.join(study.interventions)}")
         if study.primary_outcome:
             sections.append(f"PRIMARY OUTCOMES : {', '.join(study.primary_outcome)}")
         if study.secondary_outcomes:
             sections.append(f"PRIMARY OUTCOMES : {', '.join(study.secondary_outcomes)}")
         if study.start_date:
             sections.append(f"START DATE : {study.start_date}")       
         if study.completion_date:
             sections.append(f"COMPLETION DATE : {study.completion_date}") 
         sections.append(f"RESULTS POSTED : {'YES' if study.results_posted else 'NO'}") 

         if study.enrollment:
             sections.append(f"ENROLLMENT : {study.enrollment} participants") 
         if study.protocol_amendments:
             sections.append(f"PROTOCOL AMENDMENTS : {len(study.protocol_amendments)} amendmnets filed") 
         return "\n".join(sections)

     #build paper text
     def _build_paper_text(self,paper:ParsedPaper) -> str:
         '''
          Combines all a paper's fields into one labelled text block.
        Same idea as _build_study_text but for PubMed papers.
         '''
         sections = []
         sections.append(f"PMID : {paper.pmid}")
         sections.append(f"TITLE : {paper.title}")
         if paper.journal:
             sections.append(f"JOURNAL : {paper.journal}")
         if paper.pub_date:
             sections.append(f"PUBLICATION DATE : {paper.pub_date}")
         if paper.authors:
             sections.append(f"AUTHORS : {', '.join(paper.authors[:5])}")
         if paper.nct_ids_referenced:
             sections.append(f"CLINICAL TRIALS REFERENCED : {', '.join(paper.nct_ids_referenced)}")
         if paper.abstract:
             sections.append(f"ABSTRACT : {paper.abstract}")
         return "\n".join(sections)

     def _split_into_chunks(self,text:str,nct_id:str,source:str) -> list[TextChunk]:
         '''
         The core splitting algorithm. Splits one long text into
        overlapping chunks of CHUNK_SIZE words each.
         '''
         words = text.split()
         if not words:
            logger.warning(
                f"Empty text — no chunks produced | "
                f"nct_id={nct_id} | source={source}"
            )
            return []

         chunks : list[TextChunk] = []
         chunk_index = 0
         step = CHUNK_SIZE - OVERLAP_SIZE
         for start in range(0,len(words),step):
             end = start + CHUNK_SIZE
             chunk_words = words[start:end]
             if not chunk_words:
                 break

             chunk_text = " ".join(chunk_words)
             chunk = TextChunk(
                 chunk_id=f"{nct_id}_chunk_{chunk_index}",
                 nct_id=nct_id,
                 chunk_text=chunk_text,
                 chunk_index = chunk_index,
                 source=source,
                 word_count = len(chunk_words)
             )
             chunks.append(chunk)
             chunk_index += 1
         logger.info(
            f"Split complete | "
            f"nct_id={nct_id} | "
            f"total_words={len(words)} | "
            f"chunks={len(chunks)} | "
            f"chunk_size={CHUNK_SIZE} | "
            f"overlap={OVERLAP_SIZE}"
        )

         return chunks         
                          


