from fastapi import FastAPI, HTTPException, Query, Depends, Response
from fastapi.responses import StreamingResponse
from pymongo import MongoClient
from config import settings
from models import AllocationResponse, LearnerCourseAllocation, DetailedAllocationResponse
from typing import List, Optional, Dict, Any
import logging
from datetime import datetime, timedelta
import time
import csv
import io
import traceback
import functools
import asyncio
import os
import tempfile
import pandas as pd
from fastapi.responses import FileResponse
import shutil
import glob


app = FastAPI(
    title="Learner Course Allocation API",
    description="API to retrieve learner course allocations from common database",
    version="1.0.0"
)

# MongoDB connection dependency
def get_common_db():
    client = MongoClient(settings.COMMON_DB_URI)
    db = client[settings.COMMON_DB_NAME]
    try:
        yield db
    finally:
        client.close()

@app.get("/")
def read_root():
    return {"message": "Learner Course Allocation API", "status": "running"}

@app.get("/health")
def health_check():
    return {"status": "healthy", "database": settings.COMMON_DB_NAME}

@app.get("/allocations/{learner_id}", response_model=List[AllocationResponse])
def get_allocations_by_learner_id(
    learner_id: str,
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    db = Depends(get_common_db)
):
    """
    Get all course allocations for a specific learnerId
    
    - **learner_id**: The learner's ID
    - **eraServerId**: Optional filter by eraServerId
    """
    
    # Build query
    query = {"learnerId": learner_id}
    
    if eraServerId is not None:
        query["eraServerId"] = eraServerId
    
    # Fetch allocations
    collection = db["Learner_Course_Allocation"]
    allocations = list(collection.find(query))
    
    if not allocations:
        raise HTTPException(
            status_code=404,
            detail=f"No allocations found for learnerId: {learner_id}"
        )
    
    # Transform response
    response_data = []
    for allocation in allocations:
        response_data.append({
            "programId": allocation.get("programId", ""),
            "eCourseId": allocation.get("eCourseId", ""),
            "programName": allocation.get("programName", ""),
            "eCourseName": allocation.get("eCourseName", ""),
            "eraServerId": allocation.get("eraServerId", 0),
            "eraApiBaseUrl":allocation.get("eraApiBaseUrl","")
        })
    
    return response_data




@app.get("/allocations/{learner_id}/detailed", response_model=List[LearnerCourseAllocation])
def get_detailed_allocations(
    learner_id: str,
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    db = Depends(get_common_db)
):
    """
    Get detailed course allocations for a specific learnerId
    
    - **learner_id**: The learner's ID
    - **eraServerId**: Optional filter by eraServerId
    """
    
    # Build query
    query = {"learnerId": learner_id}
    
    if eraServerId is not None:
        query["eraServerId"] = eraServerId
    
    # Fetch allocations
    collection = db["Learner_Course_Allocation"]
    allocations = list(collection.find(query))
    
    if not allocations:
        raise HTTPException(
            status_code=404,
            detail=f"No allocations found for learnerId: {learner_id}"
        )
    
    return allocations

@app.get("/learner/{learner_id}/info")
def get_learner_information(
    learner_id: str,
    db = Depends(get_common_db)
):
    """
    Get learner information for a specific learnerId
    """
    
    collection = db["Learner_Information"]
    learner_info = collection.find_one({"learnerId": learner_id})
    
    if not learner_info:
        raise HTTPException(
            status_code=404,
            detail=f"No information found for learnerId: {learner_id}"
        )
    
    # Remove _id for cleaner response
    if "_id" in learner_info:
        del learner_info["_id"]
    
    return learner_info

@app.get("/getallAllocations/{learner_id}/", response_model=List[DetailedAllocationResponse])
def get_learner_details(
    learner_id: str,
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    db = Depends(get_common_db)
):
    """
    Get program and course details for a specific learnerId
    
    - **learner_id**: The learner's ID
    - **eraServerId**: Optional filter by eraServerId
    
    Returns:
    - programId, eCourseId, programName, eCourseName, eraServerId, eraApiBaseUrl
    - eCoursePatternId, batchName, learningEndDate, learnerLifeCycleEndDate
    """
    
    # Build query
    query = {"learnerId": learner_id}
    
    if eraServerId is not None:
        query["eraServerId"] = eraServerId
    
    # Fetch allocations with projection to only get needed fields
    collection = db["Learner_Course_Allocation"]
    
    # Projection to fetch only required fields
    projection = {
        "programId": 1,
        "eCourseId": 1,
        "programName": 1,
        "eCourseName": 1,
        "eraServerId": 1,
        "eraApiBaseUrl": 1,
        "eCoursePatternId": 1,
        "batchName": 1,
        "learningEndDate": 1,
        "learnerLifeCycleEndDate": 1,
    }
    
    allocations = list(collection.find(query, projection))
    
    if not allocations:
        raise HTTPException(
            status_code=404,
            detail=f"No allocations found for learnerId: {learner_id}"
        )
    
    # Transform data to ensure all fields exist with default values
    transformed_allocations = []
    for allocation in allocations:
        transformed_allocations.append({
            "programId": allocation.get("programId", ""),
            "eCourseId": allocation.get("eCourseId", ""),
            "programName": allocation.get("programName", ""),
            "eCourseName": allocation.get("eCourseName", ""),
            "eraServerId": allocation.get("eraServerId", 0),
            "eraApiBaseUrl": allocation.get("eraApiBaseUrl", ""),
            "eCoursePatternId": allocation.get("eCoursePatternId", ""),
            "batchName": allocation.get("batchName", ""),
            "learningEndDate": allocation.get("learningEndDate"),
            "learnerLifeCycleEndDate": allocation.get("learnerLifeCycleEndDate")
        })
    
    return transformed_allocations

# etl end-points
# ETL Endpoints
@app.get("/etl/stats")
def get_etl_stats(db = Depends(get_common_db)):
    """Get latest ETL statistics"""
    stats = db["etl_stats"].find_one({"_id": "latest_stats"})
    if not stats:
        return {"message": "No ETL stats available"}
    
    # Remove MongoDB _id
    if "_id" in stats:
        del stats["_id"]
    
    return stats

@app.get("/etl/history")
def get_etl_history(
    limit: int = Query(10, ge=1, le=100),
    db = Depends(get_common_db)
):
    """Get ETL run history"""
    history = list(
        db["etl_history"]
        .find({}, {"_id": 0})
        .sort("run_timestamp", -1)
        .limit(limit)
    )
    
    return {
        "total_runs": len(history),
        "history": history
    }

@app.get("/etl/updates/today")
def get_today_updates(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=1000),
    db = Depends(get_common_db)
):
    """Get today's ETL updates"""
    today = datetime.now().strftime('%Y%m%d')
    
    # Get total count for pagination info
    total = db["etl_updates"].count_documents({"date": today})
    
    # Get paginated updates
    updates = list(db["etl_updates"].find({
        "date": today
    }).sort("timestamp", -1).skip((page-1)*page_size).limit(page_size))
    
    return {
        "date": today,
        "page": page,
        "page_size": page_size,
        "total": total,
        "updates": updates
    }

@app.get("/etl/updates/learner/{learner_id}")
def get_learner_updates(
    learner_id: str,
    days: int = Query(7, ge=1, le=30),
    db = Depends(get_common_db)
):
    """Get update history for a specific learner"""
    from_date = datetime.now() - timedelta(days=days)
    
    # Get updates
    updates = list(db["etl_updates"].find({
        "learner_id": learner_id,
        "timestamp": {"$gte": from_date}
    }).sort("timestamp", -1).limit(100))
    
    # Get count for the period
    total_count = db["etl_updates"].count_documents({
        "learner_id": learner_id,
        "timestamp": {"$gte": from_date}
    })
    
    return {
        "learner_id": learner_id,
        "days": days,
        "total_updates": total_count,
        "returned_updates": len(updates),
        "updates": updates
    }


def timeout(seconds):
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            try:
                return await asyncio.wait_for(func(*args, **kwargs), timeout=seconds)
            except asyncio.TimeoutError:
                raise HTTPException(status_code=408, detail=f"Request timeout after {seconds} seconds")
        return wrapper
    return decorator


logger = logging.getLogger(__name__)


@app.post("/etl/trigger")
@timeout(300)
async def trigger_etl_manual(
    lookback_hours: int = 2,
    batch_size: int = 1000,
    max_workers: int = 10
):
    """Manually trigger ETL process"""
    try:
        logger.info(f"Starting ETL with lookback_hours={lookback_hours}")
        
        from etl import HighPerformanceETL
        
        etl = HighPerformanceETL(
            batch_size=batch_size,
            max_workers=max_workers,
            lookback_hours=lookback_hours
        )
        
        try:
            stats = await etl.run_etl()
            return {
                "status": "success",
                "message": "ETL triggered manually",
                "stats": stats
            }
        finally:
            await etl.cleanup()
            
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
    
@app.get("/center/{learning_center_code}/learners")
def get_learners_by_center(
    learning_center_code: str,
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    program_id: Optional[str] = Query(None, description="Filter by programId"),
    e_course_id: Optional[str] = Query(None, description="Filter by eCourseId"),
    db = Depends(get_common_db)
):
    """
    Get all learners and their course allocations for a specific learning center code
    
    - **learning_center_code**: The learning center code to filter by
    - **eraServerId**: Optional filter by eraServerId
    - **program_id**: Optional filter by programId
    - **e_course_id**: Optional filter by eCourseId
    
    Returns a list of learner allocations with learnerId, programId, eCourseId, eraServerId, and eraApiBaseUrl
    """
    
    # Build query
    query = {"learningCenterCode": learning_center_code}
    
    # Add optional filters
    if eraServerId is not None:
        query["eraServerId"] = eraServerId
    
    if program_id is not None:
        query["programId"] = program_id
    
    if e_course_id is not None:
        query["eCourseId"] = e_course_id
    
    # Fetch allocations
    collection = db["Learner_Course_Allocation"]
    
    # Project only the fields we need
    allocations = list(collection.find(
        query,
        {
            "_id": 0,
            "learnerId": 1,
            "programId": 1,
            "eCourseId": 1,
            "eraServerId": 1,
            "eraApiBaseUrl": 1
        }
    ))
    
    if not allocations:
        raise HTTPException(
            status_code=404,
            detail=f"No learners found for learning center code: {learning_center_code}"
        )
    
    return {
        "learning_center_code": learning_center_code,
        "total_learners": len(allocations),
        "learners": allocations
    }



@app.get("/MS-CIT/active-learners")
def get_active_learners(
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    learningCenterCode: Optional[str] = Query(None, description="Filter by learning center code"),
    programId: Optional[str] = Query(None, description="Filter by programId"),
    format: Optional[str] = Query("json", description="Response format: json or csv"),
    db = Depends(get_common_db)
):
    """
    Get active learners details (learners with learningEndDate >= current time)
    Returns 1 row per learner with consolidated information from both collections
    Supports JSON and CSV format
    """
    
    current_time = int(time.time())  # Current epoch timestamp in seconds
    
    # Build query for active learners
    query = {
        "learningEndDate": {"$gte": current_time},
        "programName":"MS-CIT"  # Active learners condition
    }
    
    # Add optional filters
    if eraServerId is not None:
        query["eraServerId"] = eraServerId
    
    if learningCenterCode is not None:
        query["learningCenterCode"] = learningCenterCode
    
    if programId is not None:
        query["programId"] = programId
    
    # Fetch active learners from Learner_Course_Allocation
    allocation_collection = db["Learner_Course_Allocation"]
    
    # Project only needed fields
    projection = {
        "learnerId": 1,
        "learnerCode": 1,
        "learningCenterCode": 1,
        "learningCenterName": 1,
        "eraServerId": 1,
        "programId": 1,
        "programName": 1,
        "eCourseId": 1,
        "eCourseName": 1,
        "learningDetails.currentSession": 1,
        "learningDetails.learningScoreDetails": 1,
        "learningDetails.completedSessionCount": 1,
        "learningDetails.completionPercentage": 1,
        "learningDetails.timeSpent": 1,
        "learningMode": 1,
        "learningStartDate": 1,
        "learningEndDate": 1,
        "confirmationMonth": 1,
        "confirmationYear": 1,
        "batchName": 1
    }
    
    active_learners = list(allocation_collection.find(query, projection))
    
    if not active_learners:
        if format == "csv":
            # Return empty CSV with headers
            output = io.StringIO()
            writer = csv.writer(output)
            writer.writerow(get_csv_headers())
            response = Response(content=output.getvalue(), media_type="text/csv")
            response.headers["Content-Disposition"] = "attachment; filename=active_learners.csv"
            return response
        else:
            return {
                "total_active_learners": 0,
                "current_time": current_time,
                "learners": []
            }
    
    # Get learner IDs to fetch information from Learner_Information collection
    learner_ids = [learner["learnerId"] for learner in active_learners]
    
    # Fetch learner information
    info_collection = db["Learner_Information"]
    learner_infos = list(info_collection.find(
        {"learnerId": {"$in": learner_ids}},
        {
            "learnerId": 1,
            "dateOfBirth": 1,
            "gender": 1,
            "legalFullName": 1,
            "mobileNo": 1,
            "emailId": 1
        }
    ))
    
    # Create a map of learnerId to info for quick lookup
    info_map = {info["learnerId"]: info for info in learner_infos}
    
    # Transform data to required format
    result = []
    for learner in active_learners:
        learner_info = info_map.get(learner["learnerId"], {})
        
        # Process learning score details by passingHeadName
        score_details = {}
        if learner.get("learningDetails") and learner["learningDetails"].get("learningScoreDetails"):
            for score in learner["learningDetails"]["learningScoreDetails"]:
                passing_head_name = score.get("passingHeadName", "")
                if passing_head_name:
                    # Get totalScore from scoreDetails
                    total_score = score.get("scoreDetails", {}).get("totalScore", 0)
                    score_details[passing_head_name] = total_score
        
        # Convert timeSpent from seconds to hours (rounded to 2 decimal places)
        time_spent_seconds = learner.get("learningDetails", {}).get("timeSpent", 0)
        time_spent_hours = round(time_spent_seconds / 3600, 2) if time_spent_seconds else 0
        
        # Convert epoch timestamps to readable dates
        learning_start_date = learner.get("learningStartDate")
        learning_end_date = learner.get("learningEndDate")
        date_of_birth = learner_info.get("dateOfBirth")
        
        learner_data = {
            # Basic learner info
            "learnerId": learner.get("learnerId", ""),
            "learnerCode": learner.get("learnerCode", ""),
            "legalFullName": learner_info.get("legalFullName", ""),
            "gender": learner_info.get("gender", ""),
            "dateOfBirth": datetime.fromtimestamp(date_of_birth).strftime('%Y-%m-%d') if date_of_birth else "",
            "mobileNo": learner_info.get("mobileNo", ""),
            "emailId": learner_info.get("emailId", ""),
            
            # Center info
            "learningCenterCode": learner.get("learningCenterCode", ""),
            "learningCenterName": learner.get("learningCenterName", ""),
            "eraServerId": learner.get("eraServerId", 0),
            
            # Program & Course info
            "programId": learner.get("programId", ""),
            "programName": learner.get("programName", ""),
            "eCourseId": learner.get("eCourseId", ""),
            "eCourseName": learner.get("eCourseName", ""),
            "batchName": learner.get("batchName", ""),
            "confirmationMonth": learner.get("confirmationMonth", ""),
            "confirmationYear": learner.get("confirmationYear", ""),
            
            # Learning progress
            "currentSession": learner.get("learningDetails", {}).get("currentSession", ""),
            "completedSessionCount": learner.get("learningDetails", {}).get("completedSessionCount", 0),
            "completionPercentage": learner.get("learningDetails", {}).get("completionPercentage", 0),
            "timeSpentHours": time_spent_hours,
            "learningMode": learner.get("learningMode", ""),
            "learningStartDate": datetime.fromtimestamp(learning_start_date).strftime('%Y-%m-%d %H:%M:%S') if learning_start_date else "",
            "learningEndDate": datetime.fromtimestamp(learning_end_date).strftime('%Y-%m-%d %H:%M:%S') if learning_end_date else "",
            
            # Score details by passingHeadName (flattened)
            "completed_session_count_score": score_details.get("Completed Session Count", 0),
            "internal_score_points": score_details.get("Internal Score (Points)", 0),
            "internal_marks_msbte": score_details.get("Internal Marks (MSBTE)", 0)
        }
        
        result.append(learner_data)
    
    # Return based on format
    if format == "csv":
        return generate_csv_response(result)
    else:
        return {
            "total_active_learners": len(result),
            "current_time": current_time,
            "learners": result
        }

def get_csv_headers():
    """Return CSV headers"""
    return [
        "Learner ID",
        "Learner Code",
        "Full Name",
        "Gender",
        "Date of Birth",
        "Mobile No",
        "Email ID",
        "Learning Center Code",
        "Learning Center Name",
        "ERA Server ID",
        "Program ID",
        "Program Name",
        "Course ID",
        "Course Name",
        "Batch Name",
        "Confirmation Month",
        "Confirmation Year",
        "Current Session",
        "Completed Session Count",
        "Completion Percentage",
        "Time Spent (Hours)",
        "Learning Mode",
        "Learning Start Date",
        "Learning End Date",
        "Completed Session Count Score",
        "Internal Score (Points)",
        "Internal Marks (MSBTE)"
    ]

def generate_csv_response(data):
    """Generate CSV response from data"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    # Write headers
    writer.writerow(get_csv_headers())
    
    # Write data rows
    for row in data:
        writer.writerow([
            row.get("learnerId", ""),
            row.get("learnerCode", ""),
            row.get("legalFullName", ""),
            row.get("gender", ""),
            row.get("dateOfBirth", ""),
            row.get("mobileNo", ""),
            row.get("emailId", ""),
            row.get("learningCenterCode", ""),
            row.get("learningCenterName", ""),
            row.get("eraServerId", ""),
            row.get("programId", ""),
            row.get("programName", ""),
            row.get("eCourseId", ""),
            row.get("eCourseName", ""),
            row.get("batchName", ""),
            row.get("confirmationMonth", ""),
            row.get("confirmationYear", ""),
            row.get("currentSession", ""),
            row.get("completedSessionCount", ""),
            row.get("completionPercentage", ""),
            row.get("timeSpentHours", ""),
            row.get("learningMode", ""),
            row.get("learningStartDate", ""),
            row.get("learningEndDate", ""),
            row.get("completed_session_count_score", ""),
            row.get("internal_score_points", ""),
            row.get("internal_marks_msbte", "")
        ])
    
    output.seek(0)
    response = Response(content=output.getvalue(), media_type="text/csv")
    response.headers["Content-Disposition"] = "attachment; filename=active_learners.csv"
    return response


# KLiC Active learners
# KLiC Learners Export

@app.get("/KLiC/active-learners/export")
async def export_klic_active_learners(
    eraServerId: Optional[int] = Query(None, description="Filter by eraServerId"),
    learningCenterCode: Optional[str] = Query(None, description="Filter by learning center code"),
    programId: Optional[str] = Query(None, description="Filter by programId"),
    db = Depends(get_common_db)
):
    """
    Export active KLiC learners as CSV by processing one eraServerId at a time
    Downloads server-wise CSVs and then concatenates them
    """
    start_time = time.time()
    current_time = int(time.time())
    
    # Create a temporary directory for server-wise CSV files
    temp_dir = tempfile.mkdtemp()
    logger.info(f"Created temp directory: {temp_dir}")
    
    try:
        # Build base query
        base_query = {
            "learningEndDate": {"$gte": current_time},
            "programName": {"$regex": "^KLiC", "$options": "i"}
        }
        
        if learningCenterCode:
            base_query["learningCenterCode"] = learningCenterCode
        if programId:
            base_query["programId"] = programId
        
        # Get server IDs to process
        if eraServerId:
            server_ids = [eraServerId]
        else:
            server_ids = db["Learner_Course_Allocation"].distinct("eraServerId", base_query)
            server_ids = [s for s in server_ids if s is not None]
            logger.info(f"Found {len(server_ids)} servers to process")
        
        if not server_ids:
            # Return empty CSV with headers
            output = io.StringIO()
            writer = csv.writer(output)
            writer.writerow(get_klic_base_csv_headers())
            response = Response(content=output.getvalue(), media_type="text/csv")
            response.headers["Content-Disposition"] = f"attachment; filename=klic_learners_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            return response
        
        # Set to store all unique passing heads
        all_passing_heads = set()
        server_files = []
        total_valid_records = 0
        total_skipped_records = 0
        
        # First pass: Download each server's data as CSV and collect passing heads
        for idx, server_id in enumerate(server_ids, 1):
            logger.info(f"Processing server {idx}/{len(server_ids)}: eraServerId={server_id}")
            
            query = base_query.copy()
            query["eraServerId"] = server_id
            
            # Fetch learners for this server
            learners = list(db["Learner_Course_Allocation"].find(query, get_projection()))
            
            if not learners:
                logger.info(f"No learners found for server {server_id}")
                continue
            
            # Filter out documents with null learnerId
            valid_learners = [l for l in learners if l.get("learnerId")]
            skipped_count = len(learners) - len(valid_learners)
            total_skipped_records += skipped_count
            
            if not valid_learners:
                logger.info(f"No valid learners (with learnerId) found for server {server_id}, skipped {skipped_count}")
                continue
            
            logger.info(f"Found {len(learners)} total learners, {len(valid_learners)} valid learners for server {server_id} (skipped {skipped_count})")
            
            # Get learner info for valid learners
            learner_ids = [l["learnerId"] for l in valid_learners]
            learner_infos = get_learner_infos(db, learner_ids)
            
            # Process data and collect passing heads
            server_data = []
            for learner in valid_learners:
                learner_info = learner_infos.get(learner["learnerId"], {})
                
                # Collect passing heads
                if learner.get("learningDetails") and learner["learningDetails"].get("learningScoreDetails"):
                    for score in learner["learningDetails"]["learningScoreDetails"]:
                        passing_head = score.get("passingHeadName", "")
                        if passing_head:
                            all_passing_heads.add(passing_head)
                
                # Create base row
                row = create_base_row(learner, learner_info)
                server_data.append(row)
            
            # Save server data to temporary CSV
            if server_data:
                server_file = os.path.join(temp_dir, f"server_{server_id}.csv")
                df = pd.DataFrame(server_data)
                
                # Convert all columns to string
                for col in df.columns:
                    df[col] = df[col].astype(str)
                
                df.to_csv(server_file, index=False)
                server_files.append(server_file)
                total_valid_records += len(server_data)
                
                logger.info(f"Saved server {server_id} data to {server_file} with {len(server_data)} records")
        
        logger.info(f"All passing heads collected: {len(all_passing_heads)}")
        logger.info(f"Total valid records: {total_valid_records}, Total skipped records: {total_skipped_records}")
        
        sorted_passing_heads = sorted(list(all_passing_heads))
        
        # Second pass: Add score columns to each server file
        for server_file in server_files:
            logger.info(f"Adding score columns to {server_file}")
            
            # Extract server ID
            server_id = int(os.path.basename(server_file).replace('server_', '').replace('.csv', ''))
            
            # Read the server CSV
            df = pd.read_csv(server_file, dtype=str)
            
            # Add score columns with NA as default
            for head in sorted_passing_heads:
                df[head] = "NA"
            
            # Fetch learners again to get scores
            query = base_query.copy()
            query["eraServerId"] = server_id
            
            all_learners = list(db["Learner_Course_Allocation"].find(query, get_projection()))
            
            # Filter out documents with null learnerId
            valid_learners = [l for l in all_learners if l.get("learnerId")]
            
            if not valid_learners:
                logger.info(f"No valid learners for server {server_id}, saving file with NA values")
                df.to_csv(server_file, index=False)
                continue
            
            learner_ids = [l["learnerId"] for l in valid_learners]
            learner_infos = get_learner_infos(db, learner_ids)
            
            # Update scores
            for idx, learner in enumerate(valid_learners):
                if idx >= len(df):
                    logger.warning(f"Row count mismatch for server {server_id}: df has {len(df)} rows, valid_learners has {len(valid_learners)}")
                    break
                
                if learner.get("learningDetails") and learner["learningDetails"].get("learningScoreDetails"):
                    for score in learner["learningDetails"]["learningScoreDetails"]:
                        passing_head = score.get("passingHeadName", "")
                        if passing_head in sorted_passing_heads:
                            total_score = score.get("scoreDetails", {}).get("totalScore", "NA")
                            df.at[idx, passing_head] = str(total_score)
            
            df.to_csv(server_file, index=False)
            logger.info(f"Updated {server_file} with score columns")
        
        # Create final concatenated CSV
        final_file = os.path.join(temp_dir, "klic_learners_final.csv")
        
        # Get all server files
        all_server_files = glob.glob(os.path.join(temp_dir, "server_*.csv"))
        
        if all_server_files:
            # Read and concatenate all files
            dfs = []
            for file in all_server_files:
                df = pd.read_csv(file, dtype=str)
                dfs.append(df)
            
            # Concatenate all dataframes
            final_df = pd.concat(dfs, ignore_index=True)
            
            # Save final concatenated file
            final_df.to_csv(final_file, index=False)
            logger.info(f"Created final concatenated CSV with {len(final_df)} records")
            
            # Remove all server files, keep only final file
            for file in all_server_files:
                os.remove(file)
                logger.info(f"Removed {file}")
            
            # Return the final file
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            
            # Read the final file to return as response
            with open(final_file, 'r', encoding='utf-8') as f:
                csv_content = f.read()
            
            response = Response(content=csv_content, media_type="text/csv")
            response.headers["Content-Disposition"] = f"attachment; filename=klic_learners_export_{timestamp}.csv"
            
            elapsed_time = time.time() - start_time
            logger.info(f"Export completed in {elapsed_time:.2f} seconds. Total records: {len(final_df)}, Skipped: {total_skipped_records}")
            
            return response
        else:
            # No data found
            output = io.StringIO()
            writer = csv.writer(output)
            headers = get_klic_base_csv_headers() + sorted_passing_heads
            writer.writerow(headers)
            response = Response(content=output.getvalue(), media_type="text/csv")
            response.headers["Content-Disposition"] = f"attachment; filename=klic_learners_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            return response
        
    except Exception as e:
        logger.error(f"Error during export: {str(e)}")
        logger.error(traceback.format_exc())
        raise HTTPException(status_code=500, detail=f"Export failed: {str(e)}")
        
    finally:
        # Clean up temporary directory after response is sent
        try:
            shutil.rmtree(temp_dir)
            logger.info(f"Cleaned up temp directory: {temp_dir}")
        except Exception as e:
            logger.error(f"Error cleaning up temp directory: {e}")

# ============= HELPER FUNCTIONS =============

def create_base_row(learner, learner_info):
    """Create base row without score details - all values as strings"""
    # Convert timeSpent to hours
    time_spent_seconds = learner.get("learningDetails", {}).get("timeSpent", 0)
    time_spent_hours = round(time_spent_seconds / 3600, 2) if time_spent_seconds else 0
    
    # Convert dates
    learning_start = learner.get("learningStartDate")
    learning_end = learner.get("learningEndDate")
    dob = learner_info.get("dateOfBirth")
    
    return {
        "Learner ID": str(learner.get("learnerId", "")),
        "Learner Code": str(learner.get("learnerCode", "")),
        "Full Name": str(learner_info.get("legalFullName", "")),
        "Gender": str(learner_info.get("gender", "")),
        "Date of Birth": str(datetime.fromtimestamp(dob).strftime('%Y-%m-%d')) if dob else "",
        "Mobile No": str(learner_info.get("mobileNo", "")),
        "Email ID": str(learner_info.get("emailId", "")),
        "Learning Center Code": str(learner.get("learningCenterCode", "")),
        "Learning Center Name": str(learner.get("learningCenterName", "")),
        "ERA Server ID": str(learner.get("eraServerId", 0)),
        "Program ID": str(learner.get("programId", "")),
        "Program Name": str(learner.get("programName", "")),
        "Course ID": str(learner.get("eCourseId", "")),
        "Course Name": str(learner.get("eCourseName", "")),
        "Batch Name": str(learner.get("batchName", "")),
        "Confirmation Month": str(learner.get("confirmationMonth", "")),
        "Confirmation Year": str(learner.get("confirmationYear", "")),
        "Current Session": str(learner.get("learningDetails", {}).get("currentSession", "")),
        "Completed Session Count": str(learner.get("learningDetails", {}).get("completedSessionCount", 0)),
        "Completion Percentage": str(learner.get("learningDetails", {}).get("completionPercentage", 0)),
        "Time Spent (Hours)": str(time_spent_hours),
        "Learning Mode": str(learner.get("learningMode", "")),
        "Learning Start Date": str(datetime.fromtimestamp(learning_start).strftime('%Y-%m-%d %H:%M:%S')) if learning_start else "",
        "Learning End Date": str(datetime.fromtimestamp(learning_end).strftime('%Y-%m-%d %H:%M:%S')) if learning_end else "",
    }

def get_learner_infos(db, learner_ids):
    """Fetch learner information for given IDs"""
    if not learner_ids:
        return {}
    
    learner_infos = list(db["Learner_Information"].find(
        {"learnerId": {"$in": learner_ids}},
        {
            "learnerId": 1,
            "dateOfBirth": 1,
            "gender": 1,
            "legalFullName": 1,
            "mobileNo": 1,
            "emailId": 1
        }
    ))
    
    return {info["learnerId"]: info for info in learner_infos}

def get_projection():
    """Return MongoDB projection"""
    return {
        "learnerId": 1,
        "learnerCode": 1,
        "learningCenterCode": 1,
        "learningCenterName": 1,
        "eraServerId": 1,
        "programId": 1,
        "programName": 1,
        "eCourseId": 1,
        "eCourseName": 1,
        "learningDetails.currentSession": 1,
        "learningDetails.learningScoreDetails": 1,
        "learningDetails.completedSessionCount": 1,
        "learningDetails.completionPercentage": 1,
        "learningDetails.timeSpent": 1,
        "learningMode": 1,
        "learningStartDate": 1,
        "learningEndDate": 1,
        "confirmationMonth": 1,
        "confirmationYear": 1,
        "batchName": 1
    }

def get_klic_base_csv_headers():
    """Return base CSV headers"""
    return [
        "Learner ID", "Learner Code", "Full Name", "Gender", "Date of Birth",
        "Mobile No", "Email ID", "Learning Center Code", "Learning Center Name",
        "ERA Server ID", "Program ID", "Program Name", "Course ID", "Course Name",
        "Batch Name", "Confirmation Month", "Confirmation Year", "Current Session",
        "Completed Session Count", "Completion Percentage", "Time Spent (Hours)",
        "Learning Mode", "Learning Start Date", "Learning End Date"
    ]

# Optional: Clean up old temp files on startup
@app.on_event("startup")
def startup_event():
    """Clean up old temp files on startup"""
    temp_dir = tempfile.gettempdir()
    pattern = os.path.join(temp_dir, "klic_learners_*.csv")
    for file in glob.glob(pattern):
        try:
            os.remove(file)
            logger.info(f"Cleaned up old temp file: {file}")
        except:
            pass

@app.post("/etl/full-sync")
@timeout(3600)  # 1 hour timeout for full sync
async def trigger_full_sync(
    batch_size: int = Query(2000, ge=500, le=5000),
    max_workers: int = Query(4, ge=1, le=8)
):
    """
    Trigger FULL SYNC ETL process - compares ALL documents using MD5 hashes
    This ensures complete data consistency. Recommended to run daily at 11:15 PM.
    
    - **batch_size**: Number of documents to process in each batch (500-5000)
    - **max_workers**: Number of parallel workers (1-8, default 4 for 4 cores)
    """
    try:
        logger.info(f"Starting FULL SYNC ETL with batch_size={batch_size}, max_workers={max_workers}")
        
        from etl import run_full_sync_async
        
        stats = await run_full_sync_async(
            batch_size=batch_size,
            max_workers=max_workers
        )
        
        return {
            "status": "success",
            "message": "Full sync ETL completed successfully",
            "stats": stats
        }
            
    except Exception as e:
        logger.error(f"Error in full sync: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/etl/full-sync/history")
def get_full_sync_history(
    limit: int = Query(10, ge=1, le=50),
    db = Depends(get_common_db)
):
    """Get full sync run history"""
    history = list(
        db["full_sync_history"]
        .find({}, {"_id": 0})
        .sort("run_start_time", -1)
        .limit(limit)
    )
    
    return {
        "total_runs": len(history),
        "history": history
    }

@app.get("/etl/full-sync/mismatches/{run_id}")
def get_full_sync_mismatches(
    run_id: str,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db = Depends(get_common_db)
):
    """Get mismatch details for a specific full sync run"""
    total = db["full_sync_mismatches"].count_documents({"run_id": run_id})
    
    mismatches = list(
        db["full_sync_mismatches"]
        .find({"run_id": run_id}, {"_id": 0})
        .skip((page-1) * page_size)
        .limit(page_size)
    )
    
    return {
        "run_id": run_id,
        "page": page,
        "page_size": page_size,
        "total": total,
        "mismatches": mismatches
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)



# curl http://localhost:8000/

#curl http://localhost:8000/health

# curl "http://localhost:8000/allocations/12121212"
# curl "http://localhost:8000/allocations/12121212/detailed"   -- get detail information of learner
# http://localhost:8000/learner/12121212/info   -- get learner information


# POST http://localhost:8000/etl/trigger (uses defaults)
# POST http://localhost:8000/etl/trigger?lookback_hours=4&batch_size=500 (custom parameters)

# Get update stats via API
# curl "http://localhost:8000/etl/updates/today?page=1&page_size=10" -- not working
# curl "http://localhost:8000/etl/updates/learner/12121212?days=7"   -- not working


# http://localhost:8000/center/54547771/learners

# Get all active learners
# curl "http://localhost:8000/dashboard/active-learners"

# Filter by eraServerId
#  curl "http://localhost:8000/dashboard/active-learners?eraServerId=10"

# Filter by learning center code
# curl "http://localhost:8000/dashboard/active-learners?learningCenterCode=TEST9665"


#### for csv download

# Get JSON format (default)
# curl "http://localhost:8000/dashboard/active-learners"

# Get CSV format (downloads as file)
# curl "http://localhost:8000/dashboard/active-learners?format=csv" --output active_learners.csv

# With filters in CSV format
# curl "http://localhost:8000/dashboard/active-learners?eraServerId=10&format=csv" --output active_learners_era10.csv



