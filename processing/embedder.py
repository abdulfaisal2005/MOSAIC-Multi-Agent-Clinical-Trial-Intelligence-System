import asyncio
from dataclasses import dataclass
from langchain_google_genai import GoogleGenerativeAIEmbeddings
from processing.chunker import TextChunk
from config.settings import settings
from config.logging_config import setup_logging

logger = setup_logging(__name__)

BATCH_SIZE = 50
RETRY_ATTEMPTS = 3
RETRY_SLEEP_SECONDS = 2

#EMBEDED CHunk CLass
@dataclass
class EmbeddedChunk:
    '''
    A TextChunk that has been enriched with its vector embedding.
    '''
    chunk_id : str
    nct_id : str
    chunk_text : str
    chunk_index : int
    source : str
    word_count : int
    embedding : list[float]


#embedder class
class Embedder:
    '''
    Converts TextChunks into EmbeddedChunks using Google's 
    gemini-embedding-2
    '''
    def __init__(self):
        self._embeddings = GoogleGenerativeAIEmbeddings(
    model="gemini-embedding-2",
    google_api_key=settings.gemini_api_key,
    output_dimensionality=1536
    )


        logger.info(f"Embedder initialized with model : {settings.gemini_embedding_model}")
    

    # embed a list of text chunks
    async def embed_chunks(self,chunks:list[TextChunk]) -> list[EmbeddedChunk]:
        '''
         Converts a list of TextChunks into EmbeddedChunks.
        '''
        if not chunks:
            # Nothing to embed — return empty list immediately.
            logger.warning("embed_chunks called with empty list — nothing to do")
            return []

        logger.info(
            f"Starting embedding | "
            f"total_chunks={len(chunks)} | "
            f"batch_size={BATCH_SIZE} | "
            f"model={settings.gemini_embedding_model}"
        )

        all_embedded : list[EmbeddedChunk] = []
        batches = self._create_batches(chunks)
        for batch_num , batch in enumerate(batches):
            logger.info(
                f"Embedding batch {batch_num + 1}/{len(batches)} | "
                f"chunks_in_batch={len(batch)}"
            )

            embedded_batch = await self._embed_batch_with_retry(
                batch = batch,
                batch_num=batch_num
            )
            all_embedded.extend(embedded_batch)
            if batch_num < len(batches) -1 :
                await asyncio.sleep(0.5)
        logger.info(
            f"Embedding complete | "
            f"total_embedded={len(all_embedded)} | "
            f"total_input={len(chunks)} | "
            f"skipped={len(chunks) - len(all_embedded)}"
        )

        return all_embedded        

    def _create_batches(
            self,
            chunks : list[TextChunk],
    ) -> list[list[TextChunk]]:
        '''
        Splits a flat list of chunks into smaller batches
        '''
        return [
            chunks[i:i+BATCH_SIZE]
            for i in range(0,len(chunks),BATCH_SIZE)
        ]

    async def _embed_batch_with_retry(
            self,
            batch : list[TextChunk],
            batch_num : int,
    ) -> list[EmbeddedChunk]:
        '''
        Embeds one batch of chunks , retrying on failure
        '''
        for attempt in range(1,RETRY_ATTEMPTS+1):
            try:
                return await self._embed_batch(batch=batch)
            except Exception as e:
                if attempt < RETRY_ATTEMPTS:
                    logger.warning(
                        f"Embedding failed | "
                        f"batch={batch_num + 1} | "
                        f"attempt={attempt}/{RETRY_ATTEMPTS} | "
                        f"error={e} | "
                        f"retrying in {RETRY_SLEEP_SECONDS}s..."
                    )
                    await asyncio.sleep(RETRY_SLEEP_SECONDS)                    
                else :
                    logger.error(
                        f"Embedding failed after {RETRY_ATTEMPTS} attempts | "
                        f"batch={batch_num + 1} | "
                        f"error={e} | "
                        f"skipping this batch"
                    )
                    return []

        return []                        


    async def _embed_batch(
            self,
            batch : list[TextChunk],
    ) -> list[EmbeddedChunk]:
        '''
         Makes ONE Gemini API call to embed an entire batch of chunks.
        '''

        texts = [chunk.chunk_text   for chunk in batch]
        vectors = await self._embeddings.aembed_documents(texts)
        embedded_chunks : list[EmbeddedChunk] = []
        for i , chunk in enumerate(batch):
            embedding_vector = vectors[i]
            embedded_chunk = EmbeddedChunk(
                chunk_id=chunk.chunk_id,
                nct_id=chunk.nct_id,
                chunk_text=chunk.chunk_text,
                chunk_index=chunk.chunk_index,
                source=chunk.source,
                word_count=chunk.word_count,
                embedding=embedding_vector
            )

            embedded_chunks.append(embedded_chunk)
        logger.info(
            f"Batch embedded successfully | "
            f"chunks={len(embedded_chunks)} | "
            f"embedding_dims={len(embedded_chunks[0].embedding) if embedded_chunks else 0}"
        )

        return embedded_chunks
        

    








    
