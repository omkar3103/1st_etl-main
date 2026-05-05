from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, GetJsonSchemaHandler
from pydantic_core import core_schema
from bson import ObjectId
from datetime import datetime

class PyObjectId:
    """Custom type for handling MongoDB ObjectId in Pydantic v2"""
    
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler) -> core_schema.CoreSchema:
        """
        Define how the type is validated in Python.
        This replaces the old __get_validators__ method.
        """
        def validate_object_id(value: Any) -> ObjectId:
            if isinstance(value, ObjectId):
                return value
            if isinstance(value, str) and ObjectId.is_valid(value):
                return ObjectId(value)
            raise ValueError("Invalid ObjectId")
        
        return core_schema.no_info_plain_validator_function(validate_object_id)
    
    @classmethod
    def __get_pydantic_json_schema__(cls, core_schema: core_schema.CoreSchema, handler: GetJsonSchemaHandler) -> dict[str, Any]:
        """
        Define how the type appears in JSON schema.
        This replaces the old __modify_schema__ method.
        """
        json_schema = handler(core_schema)
        json_schema.update(type="string", examples=["507f1f77bcf86cd799439011"])
        return json_schema

class AllocationResponse(BaseModel):
    programId: str = ""
    eCourseId: str = ""
    programName: Optional[str] = None 
    eCourseName: Optional[str] = None
    eraServerId: int = 0
    eraApiBaseUrl: str = ""

    class Config:
        arbitrary_types_allowed = True
        json_encoders = {ObjectId: str}
        from_attributes = True

class DetailedAllocationResponse(BaseModel):
    programId: str = ""
    eCourseId: str = ""
    programName: Optional[str] = None 
    eCourseName: Optional[str] = None 
    eraServerId: int = 0
    eraApiBaseUrl: str = ""
    eCoursePatternId: str = ""
    batchName: str = ""
    learningEndDate: Optional[int] = None
    learnerLifeCycleEndDate: Optional[int] = None

    class Config:
        arbitrary_types_allowed = True
        json_encoders = {ObjectId: str}
        from_attributes = True

class LearningBlock(BaseModel):
    hasBlocked: bool = False
    blockedDate: Optional[str] = None
    blockDates: int = 0

    class Config:
        arbitrary_types_allowed = True

class ScoreDetail(BaseModel):
    passingHeadCode: str = ""
    passingHeadName: str = ""
    passingHeadDisplayName: str = ""
    scoreDetails: Dict[str, Any] = {}
    maxMarks: float = 0.0

    class Config:
        arbitrary_types_allowed = True

class LearningDetails(BaseModel):
    currentSession: str = ""
    currentSessionId: str = ""
    nextSequentialAggregationId: str = ""
    nextSequentialSessionId: str = ""
    learningScoreDetails: List[ScoreDetail] = []
    learningStartedOn: int = 0
    currentNodeAggregationId: str = ""

    class Config:
        arbitrary_types_allowed = True

class LearnerCourseAllocation(BaseModel):
    id: PyObjectId = Field(default=None, alias="_id")
    learnerId: str = ""
    learnerCode: str = ""
    learnerCourseId: str = ""
    learningCenterId: str = ""
    learningCenterCode: str = ""
    learningCenterName: str = ""
    confirmationMonth: int = 0
    confirmationYear: int = 0
    batchName: str = ""
    programId: str = ""
    programName: Optional[str] = None
    eCourseId: str = ""
    eCourseName: Optional[str] = None 
    eCourseVersion: Optional[str] = None
    eCoursePatternId: str = ""
    dateOfTransfer: int = 0
    eCourseImage: Optional[str] = None
    learningEndDate: Optional[int] = None
    learningStartDate: Optional[int] = None
    learnerLifeCycleEndDate: Optional[int] = None
    learnerCoursePrefLanguageCode: str = ""
    learningBlock: Optional[LearningBlock] = None
    learningDetails: Optional[LearningDetails] = None
    learningMode: str = ""
    eraServerId: Optional[int] = None

    class Config:
        arbitrary_types_allowed = True
        json_encoders = {ObjectId: str}
        populate_by_name = True