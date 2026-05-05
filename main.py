# import argparse
# import sys
# from migration import run_migration
# from api import app
# import uvicorn

# def main():
#     parser = argparse.ArgumentParser(description="MongoDB Migration and API Service")
#     parser.add_argument("command", choices=["migrate", "api", "full"], 
#                        help="Command to execute: migrate, api, or full")
    
#     args = parser.parse_args()
    
#     if args.command == "migrate":
#         print("Running migration...")
#         run_migration()
        
#     elif args.command == "api":
#         print("Starting API server...")
#         uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=True)
        
#     elif args.command == "full":
#         print("Running migration and starting API...")
#         run_migration()
#         print("\nMigration completed. Starting API server...")
#         uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=True)
    
#     else:
#         print("Invalid command")
#         sys.exit(1)

# if __name__ == "__main__":
#     main()


import argparse
import sys
from migration import run_migration
from api import app
import uvicorn

def main():
    parser = argparse.ArgumentParser(description="Learner Course Allocation System")
    parser.add_argument("command", choices=["migrate", "api", "full", "etl", "etl-schedule"], 
                       help="Command to execute")
    
    args = parser.parse_args()
    
    if args.command == "migrate":
        print("Running migration...")
        run_migration()
        
    elif args.command == "api":
        print("Starting API server...")
        uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=True)
        
    elif args.command == "full":
        print("Running migration and starting API...")
        run_migration()
        print("\nMigration completed. Starting API server...")
        uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=True)
    
    elif args.command == "etl":
        import asyncio
        from incremental_etl.logging_config import configure_etl_logging
        from incremental_etl import IncrementalETL
        configure_etl_logging()

        async def _run_once():
            etl = IncrementalETL()
            await etl.run_etl()

        asyncio.run(_run_once())

    elif args.command == "etl-schedule":
        import asyncio
        from incremental_etl.logging_config import configure_etl_logging
        from incremental_etl import ScheduledETL
        configure_etl_logging()

        async def _run_scheduled():
            scheduler = ScheduledETL()
            try:
                await scheduler.run_scheduled()
            except KeyboardInterrupt:
                scheduler.stop()

        asyncio.run(_run_scheduled())
    
    else:
        print("Invalid command")
        sys.exit(1)

if __name__ == "__main__":
    main()