

import os
from dotenv import load_dotenv

load_dotenv()

class Settings:
    # Simple source databases list (update with your 6 actual sources)
    SOURCE_DBS = [
        {
            "name": "Source1",
            "uri": os.getenv("MONGO_SOURCE_URI_1", "mongodb://reader:reader%23123@10.15.20.80:27017/?authSource=ERALive_2&directConnection=true"),
            "db_name": "ERALive_2"
        }
    ]
    
    # Common database
    COMMON_DB_URI = os.getenv("MONGO_COMMON_URI", "mongodb://eralive:eralive%23123@10.15.20.80:27017/?authSource=admin&directConnection=true")
    
    COMMON_DB_NAME = os.getenv("MONGO_COMMON_DB", "common_LCA")

settings = Settings()

