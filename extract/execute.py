import os, sys, requests, time
from zipfile import ZipFile 
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
from pyspark.sql.functions import col, explode 
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__),'..'))) 
from utility.utility import setup_logging, format_time

#OS module for directly interacting with the OS 
#sys module to get argument passed during exectuion
#of the program
#requests library to hit kaggle url 
#zipfile module to extract content from downloaded zip file 

def download_zip_file(logger,url, output_dir):
    response = requests.get(url, stream = True)
    os.makedirs(output_dir, exist_ok=True) 
    if response.status_code == 200:
        filename = os.path.join(output_dir, "downloaded.zip")
        with open(filename,"wb") as f:
            for chunk in response.iter_content(chunk_size = 8192):
                if chunk:
                    f.write(chunk) 
        logger.info(f"Downloaded zip file: {filename}")
        return filename 
    else: 
        raise Exception(f"Failed to download file: Status code:{response.status_code}")

#Function to extract contents from downloaded zip file
def extract_zip_file(logger,zip_filename, output_dir):

    with ZipFile(zip_filename, "r") as zip_file: 
        zip_file.extractall(output_dir) 


    logger.info(f"Extracted files written to: {output_dir}")
    logger.info("Removing the zip file") 
    os.remove(zip_filename)

#Function to fix json files not supported by pyspark 
def fix_json_dict(logger,output_dir): 
    import json 
    file_path = os.path.join(output_dir,"dict_artists.json") 
    with open(file_path, "r") as f:
        data = json.load(f) 
    with open(os.path.join(output_dir, "fixed_da.json"),"w", encoding="utf-8") as f_out:
        for key,value in data.items():
            record = {"id": key, "related_ids":value}
            json.dump(record, f_out, ensure_ascii= False)
            f_out.write("\n")
        logger.info(f"File {file_path} has been fixed and written to {output_dir} as fixed_da.json")
    logger.info("Removing the original file")
    os.remove(file_path) 

if __name__ == "__main__":
    logger = setup_logging("load.log")
    logger.info("Extraction stage started")
    start = time.time()
    if len(sys.argv)<2: 
        logger.error("Extraction path is required") 
        logger.error("Examine usage:")
        logger.info("python3 execute.py /home/seer/Workspace/etl/Extraction")
    else: 
        try:
            logger.info("Starting Extraction Engine")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/1993933/3294812/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250806%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250806T024547Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=0395c0d1672acedf6db06e7654c3b0ba828be4924a20e7bf83e201b16519de23cb43a4f935b3fbc0cd3bf9ea416a9e4726cce16126c62ef50f61d850a9d0fe69fcc1d806633233dfa317d9e07fa3b478f63fc2ea86f4caa92b563babab5a5f67f92e87916420a3a107299e1c9e3a51213709caf282e7ec725882f86d2a8b27ae5792b553a0008313c4410094d7913fdcd91bd6b1782c618c053378e3614ad6e8c5858f7ffe13b14a4ce721d245ccedf3a7b2ea673ab768dbdd71541cc9ae5bb7fe504521f617a1a9fc0414c2ac0f03aa06bd13f66591fd2e4d9ab836880afc579c9d1877c992a98567efb8c235a4dfc126112dede652f6f19e738067ad2ec894"
            zip_filename = download_zip_file(logger, KAGGLE_URL, EXTRACT_PATH)
            extract_zip_file(logger,zip_filename, EXTRACT_PATH) 
            fix_json_dict(logger,EXTRACT_PATH)
            logger.info("Extraction successfully completed!!!")
        except Exception as e:
            logger.error(f"Error: {e}")
    logger.info("Extraction stage completed")
    end = time.time()
    logger.info(f"Total time taken {format_time(end-start)}")
    