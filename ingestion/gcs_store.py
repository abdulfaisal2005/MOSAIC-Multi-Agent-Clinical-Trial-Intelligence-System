import json
import asyncio
from typing import Any
from google.cloud import storage
from config.settings import settings
from config.logging_config import setup_logging
from ingestion.document_parser import ParsedPaper , ParsedStudy

logger = setup_logging(__name__)
#__name__ = "ingestion.gcs_store"

#folder paths inside the buckets
PREFIX_RAW_STUDIES = "raw/studies"
PREFIX_RAW_PAPERS = "raw/papers"
PREFIX_PROCESSED_STUDIES  = "processed/studies"
PREFIX_PROCESSED_PAPERS = "processed/papers"

class GCSStore:
    '''
    Handles saving data to and loading data from Google Cloud Storage.
    '''
    def __init__(self):
        self._client = storage.Client(project=settings.gcp_project_id)
        self._bucket = self._client.bucket(settings.gcs_bucket_name)
        logger.info(
            f"GCSStore initialised | "
            f"bucket={settings.gcs_bucket_name} | "
            f"project={settings.gcp_project_id}"
        )


    #save the raw study
    async def save_raw_study(
            self,
            nct_id : str,
            data : dict[str,Any]
    ) -> str:
        '''
         Saves the EXACT, untouched API response for one study.

        Call this the moment you receive data from the API —
        BEFORE any cleaning or parsing happens. This way, even
        if the parser has a bug, the original is always safe.
        '''
        gcs_path = f"{PREFIX_RAW_STUDIES}/{nct_id}.json"
        await self._upload_json(path=gcs_path , data = data)
        logger.info(
            f"Saved raw study | nct_id={nct_id} | path={gcs_path}"
        )

        return gcs_path



    #save the raw paper
    async def save_raw_paper(
            self,
            pmid:str,
            data : dict[str,Any]
    ) -> str :
        '''
         Saves the EXACT, untouched data for one PubMed paper.
        Same idea as save_raw_study — but for papers.
        '''
        gcs_path = f"{PREFIX_RAW_PAPERS}/{pmid}.json"
        await self._upload_json(path=gcs_path , data = data)
        
        logger.info(f"Saved raw paper | pmid={pmid} | path={gcs_path}")
        return gcs_path

    #saves the clean - parsed study
    async def save_parsed_study(self, study: ParsedStudy) -> str:
        """
        Saves the CLEANED version of a study — after document_parser.py
        has already processed it into a ParsedStudy object.
        """

        gcs_path = f"{PREFIX_PROCESSED_STUDIES}/{study.nct_id}.json"

        await self._upload_json(
            path=gcs_path,
            data=study.model_dump(),
            # study.model_dump() is a Pydantic method that converts
            # our ParsedStudy OBJECT back into a plain Python dictionary.
            # We need a plain dict because that is what gets turned
            # into JSON text for saving — Pydantic objects cannot be
            # saved directly, only their dict version can.
        )

        logger.info(
            f"Saved parsed study | nct_id={study.nct_id} | path={gcs_path}"
        )
        return gcs_path

    #saves the clean - parsed paper
    async def save_parsed_paper(
            self,
            paper:ParsedPaper
    ) -> str :
        '''
        Saves the cleaned version of a paper
        '''
        gcs_path = f"{PREFIX_PROCESSED_PAPERS}/{paper.pmid}.json"
        await self._upload_json(
            path=gcs_path,
            data = paper.model_dump())
        
        logger.info(
            f"Saved parsed paper | pmid={paper.pmid} | path={gcs_path}"
        )
        return gcs_path

    async def load_parsed_study(self,nct_id:str) ->ParsedStudy | None:
        '''
        """
        Loads a previously saved, cleaned study back from GCS.
        '''
        gcs_path = f"{PREFIX_PROCESSED_STUDIES}/{nct_id}.json"
        data = await self._download_json(path=gcs_path)
        if not data:
            return None
        return ParsedStudy(**data)

    #list all studies we have already processed
    async def list_processed_studies(self) -> list[str]:
        '''
         Returns a list of every study's NCT ID currently saved
        in the "processed" folder of our bucket.
        '''

        blobs = await asyncio.to_thread(
            self._bucket.list_blobs,
            prefix = PREFIX_PROCESSED_STUDIES
        )

        nct_ids = []
        for blob in blobs:
            filename = blob.name.split("/")[-1]
            nct_id = filename.replace(".json","")
            if nct_id:
                nct_ids.append(nct_id)

        logger.info(f"Listed processed studies | count={len(nct_ids)}")
        return nct_ids


    async def _upload_json(
            self,
            path:str,
            data : dict[str,Any]
    ) -> None :
        '''
        The shared internal method that ACTUALLY does the uploading.
        Every save_* method above eventually calls this one.
        '''
        json_bytes = json.dumps(data,indent=2,default=str).encode("utf-8")
        blob = self._bucket.blob(path)
        await asyncio.to_thread(
            blob.upload_from_string,
            json_bytes,
            content_type="application/json"
        )
    async def _download_json(
        self,
        path: str,
    ) -> dict[str, Any] | None:
        """
        The shared internal method that downloads a file from GCS
        and converts it back into a Python dictionary.
        """

        try:
            blob = self._bucket.blob(path)
            # Point to the file we want to download.

            json_bytes = await asyncio.to_thread(blob.download_as_bytes)
            # Download the file's raw content as bytes.
            # Again wrapped in asyncio.to_thread() since this
            # Google library call is synchronous by default.

            return json.loads(json_bytes.decode("utf-8"))
            # Step 1: .decode("utf-8") turns the raw bytes back
            #         into readable text.
            # Step 2: json.loads(...) turns that JSON text back
            #         into a Python dictionary we can work with.

        except Exception as e:
            if "404" in str(e) or "Not Found" in str(e):
                # A 404 simply means "this file does not exist".
                # This is an EXPECTED situation sometimes — not a bug.
                logger.warning(f"File not found in GCS | path={path}")
            else:
                # Anything else is a real, unexpected problem —
                # log it as an error so we can investigate.
                logger.error(
                    f"Failed to download from GCS | path={path} | error={e}"
                )
            return None
    
    