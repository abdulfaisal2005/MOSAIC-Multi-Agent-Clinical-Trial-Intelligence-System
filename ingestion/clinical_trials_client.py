import asyncio
import requests
from typing import Any

from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type
)

from config.settings import settings
from config.logging_config import setup_logging
logger = setup_logging(__name__)


BASE_URL = settings.clinical_trials_base_url.rstrip("/")
if not BASE_URL.endswith("/api/v2"):
    BASE_URL = f"{BASE_URL}/api/v2"
PAGE_SIZE = settings.clinical_trials_page_size
REQUEST_TIMEOUT = 30
MAX_RETRIES = 3
HEADERS = {
    "Accept" : "application/json",
    "User-Agent" : "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
}

# client class

class ClinicalTrialsClient:
    '''
    this client handles everything needed to talk to the API
    opening and closing the HTTp session
    handling pagination
    retrying auto when the network fails
    '''

    def __init__(self):
        self._session : requests.Session | None = None

    async def __aenter__(self) -> "ClinicalTrialsClient":
        '''
        Called auto when we enter async with block
        creates the HTTP session and sets the shared headers
        '''
        self._session = requests.Session()
        self._session.headers.update(HEADERS)
        logger.info("ClinicalTrials client opened")
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        '''
        this method is called auto when we exit the "async with" block
        closses the HTTP session and releases  the connection
        '''

        if self._session:
            # only close if the session was actually created
            self._session.close()
            logger.info("Clinical Trials client closed")

     # ── CORE METHOD: SEARCH STUDIES ───────────────────
    async def search_studies(
            self,
            condition : str | None = None,
            intervention : str | None = None,
            sponsor : str | None = None,
            status : list[str] | None = None,
            max_results = 100,
    ) -> list[dict[str,Any]]:
        '''
        Search clinicaltrials.gov and returns a list of study records
        dict : returns : study fields - nct_id , title , sponsor , outcomes , dates
        '''
        all_studies : list[dict[str,Any]] = []
        next_page_token : str | None = None
        page_number = 0
        logger.info(
            f"Searching studies | "
            f"Condition = {condition} | "
            f"intervention = {intervention} | "
            f"sponsor = {sponsor} | "
            f"max_results = {max_results} | "
        )

        #pagination loop
        while len(all_studies) < max_results:
            page_number += 1
            params = self._build_search_params(
                condition = condition,
                intervention = intervention,
                sponsor = sponsor,
                status = status,
                page_token=next_page_token
            )
            # returns : dict : {"pageSize" : 100 , "format" : "json"  , "query.condition":diabetes}

            resposne_data = await self._fetch_page(params=params)
            if not resposne_data:
                break
            page_studies = resposne_data.get("studies",[])
            if not page_studies:
                logger.info("No more studies available - pagination complete")
                break
            all_studies.extend(page_studies)
            logger.info(
                f"Page {page_number} | "
                f"fetches = {len(page_studies)} | "
                f"total so far = {len(all_studies)} | "
            )

            next_page_token = resposne_data.get("nextPageToken")
            if not next_page_token:
                logger.info("Last page reached - no nextPageToken in response")
                break

        all_studies = all_studies[:max_results]
        logger.info(
            f"Search complete | "
            f"total studies returned = {len(all_studies)}"
        )

        return all_studies


    
     # ── CORE METHOD: FETCH ONE STUDY BY ID ───────────────────
    #fetch study by ID
    async def fetch_study(self,nct_id:str) -> dict[str,Any] | None:
        '''
        fetches the complete record for 1 specific study by nct_id
        '''

        logger.info("Fetching study | nct_id = {nct_id}")
        def _get_study():
            return self._session.get(
                f"{BASE_URL}/studies/{nct_id}",
                timeout=REQUEST_TIMEOUT
            )

        try :
            response = await asyncio.to_thread(_get_study)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as e:
            logger.warning(
                f"Study not found | "
                f"nct_id = {nct_id} | "
                f"status = {e.response.status_code}"
            )

            return None
        except Exception as e:
            logger.error(
                f"Failed to fetch study | "
                f"nct_id = {nct_id}"
                f"error = {e}"
            )

    def _build_search_params(
            self,
            condition : str | None,
            intervention : str | None,
            sponsor : str | None,
            status : list[str] | None,
            page_token : str | None
    ) -> dict[str,Any]:
        '''
        builds the query parameter dictionary for one api request
        '''
        params : dict[str,Any] = {
            "pageSize" : PAGE_SIZE,
            "format" : "json"
        }

        if condition:
            params["query.cond"] = condition
        if intervention:
            params["query.intr"] = intervention
        if sponsor:
            params["query.spons"] = sponsor
        if status:
            params["filter.overallStatus"] = "|".join(status)
        if page_token:
            params["pageToken"] = page_token

        return params

    @retry(
        stop = stop_after_attempt(MAX_RETRIES),
        wait = wait_exponential(multiplier=1,min=1,max=8),
        retry = retry_if_exception_type ((
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError
        ))
    )

    async def _fetch_page(self,params:dict[str,Any]) -> dict[str,Any] | None :
        '''
        Makes one GET request to studies endpoint
        '''
        def _get():
            # inner functions that makes the actual HTTP request
            return self._session.get(
                f"{BASE_URL}/studies",
                params=params,
                timeout=REQUEST_TIMEOUT
            )

        try:
            response = await asyncio.to_thread(_get)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.Timeout:
            logger.warning(
                f"Request timed out {REQUEST_TIMEOUT}s - retrying...."
            )
            raise
        except requests.exceptions.ConnectionError:
            logger.warning("COnnection Error - retrying....")
            raise
        except requests.exceptions.HTTPError as e:
            logger.error(
                f"HTTP error from API | "
                f"status = {e.response.status_code} |"
                f"url = {e.response.url}"
            )
            return None
        except Exception as e:
            logger.error(
                f"Unexpected error fetching page | "
                f"error = {e}"
            )
            return None
        
        
