import os
import pymongo
import logging
import smtplib
import sys
import asyncio
import pandas as pd
from telegram_alarm import send_error_to_telegram


# Load environmental variables for email
EMAIL_ADDRESS = os.environ.get('EMAIL')
EMAIL_PASSWORD = os.environ.get('EMAIL_PASSWORD')


# Function to establish a MongoDB connection
def mongo_connection(region):
    logging.info(f"Establishing connection to MongoDB for region: {region}")

    # Define the base names for each region
    base_map = {
        "EU": "white-mongo-eu",
        "RU": "white-mongo-ru",
        "US": "white-mongo-us",
        "CA": "white-mongo-ca",
        "AU": "white-mongo-anz"
    }

    if region not in base_map:
        raise ValueError(f"Invalid region '{region}'")

    base = base_map[region]
    # Try sec-1, sec-2, then prim
    host_variants = ["sec-1", "sec-2", "prim"]
    hosts = [
        os.environ.get(f"{base}-sec-1"),
        os.environ.get(f"{base}-sec-2"),
        os.environ.get(f"{base}-prim")
    ]
    errors = []
    for idx, host in enumerate(hosts):
        if not host:
            errors.append(f"No URI for {base} variant {idx+1}")
            continue
        try:
            client = pymongo.MongoClient(f"mongodb://{host}", serverSelectionTimeoutMS=5000)
            # Try a simple command to check connection
            client.admin.command('ping')
            hostname = f"{base}-{host_variants[idx]}"
            logging.info(f"Connected to Mongo database in {region} region using host name: {hostname}")
            return client
        except Exception as e:
            errors.append(str(e))
            logging.warning(f"Failed to connect to {host}: {e}")

    # If all fail, send error email and exit
    logging.error(f'All MongoDB connection attempts failed for region {region}: {errors}')
    #error_email = "materukhin_e_v@mail.ru"
    #error_subject = f"MongoDB is not responding for region {region}"
    #error_message = EmailMessage()
    #error_message['Subject'] = error_subject
    #error_message['From'] = EMAIL_ADDRESS
    #error_message['To'] = error_email
    #error_message.set_content(f"An error occurred during MongoDB data processing for region {region}: {errors}")
    #error_message.set_content(f"Script ETL - Full Script.py ")
    error_message = f"""
    Subject: MongoDB is not responding for region {region}
    Script: ETL {region} - Full Script.py
    Error details: {errors}
    """
    # Send error to Telegram
    asyncio.run(send_error_to_telegram(error_message))

    #with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
        #smtp.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
        #smtp.send_message(error_message)
    #logging.info(f'Error notification email sent to {error_email}')
    logging.error(f'There was an error during MongoDB data parsing. Processing was stopped')
    # stop the script       
    sys.exit(1)


def fetch_mongodb_data(pipeline, collection_name, db_name, regions):
    """
    Retrieve data from MongoDB for the given pipeline, collection, and database across specified regions.
    Adds a 'cluster' column to indicate the region from which the data was fetched.
    """
    data_frames = []
    
    for region in regions:
        logging.info(f"Fetching data from database '{db_name}', collection '{collection_name}' in region '{region}'")
        
        # Establish connection and get the collection object
        client = mongo_connection(region)
        db = client[db_name]
        collection = db[collection_name]
        
        # Execute the aggregation pipeline and convert the result to a DataFrame
        cursor = collection.aggregate(pipeline)
        df = pd.DataFrame(list(cursor))
        
        if df.empty:
            logging.error(f"No data returned for region '{region}' in collection '{collection_name}'.")
        else:
            # Add region information to the DataFrame
            df['cluster'] = region
            data_frames.append(df)
    
    if data_frames:
        combined_df = pd.concat(data_frames, ignore_index=True)
        return combined_df
    else:
        logging.error("No data fetched from any region.")
        return pd.DataFrame()  # Return an empty DataFrame if no data was retrieved



def mongo_organization_data(limit_date_ts):
    """Fetches organization data from MongoDB using aggregation pipeline."""
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$project": {
                "organization_id": "$_id",
                "name": "$Name",
          	    "type": "$Type",
          	    "is_deleted": "$Deleted.Deleted",
                "created_at": {"$toDate": "$Created.At"},
                "updated_at": {"$toDate": "$Revision.UpdatedAt"}
            }
        }
    ]
    return pipeline

def mongo_account_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts},
                    "_id": {"$ne": "d0140cch3a2elsmjqc7g"}}},
        {"$unwind": "$OrganizationIDs"},
        {"$project": {
                "account_id": "$_id",
                "login_diagnocat": "$Email",
          	    "organization_id": "$OrganizationIDs",
          	    "is_deleted": "$Deleted.IsDeleted",
                "created_at": {"$toDate": "$Created.At"},
                "updated_at": {"$toDate": "$Revision.At"}
            }
        }
    ]
    return pipeline

def mongo_subscription_data(limit_date_ts):
    pipeline = [
        {
            "$match": {
                "Created.At": {"$gt": limit_date_ts}
            }
        },
        {
            "$project": {
                "subscription_id": "$_id",
                "account_id": "$AccountID",
                "name": "$Model.Name",
                "plan_type": "$Model.Type",
                "lifetime_months": {
                    "$cond": {
                        "if": {"$or": [
                            {"$eq": ["$Model.SubscriptionKind.LifeTimeMonths", None]},
                            {"$not": [{"$isNumber": "$Model.SubscriptionKind.LifeTimeMonths"}]}
                        ]},
                        "then": 0,
                        "else": {"$toInt": "$Model.SubscriptionKind.LifeTimeMonths"}
                    }
                },
                "status": "$Status",
                "start_date": {
                    "$dateToString": {
                        "format": "%Y-%m-%d",
                        "date": {"$toDate": "$Start"}
                    }
                },
                "end_date": {
                    "$dateToString": {
                        "format": "%Y-%m-%d",
                        "date": {"$toDate": "$End"}
                    }
                },
                "is_deleted": "$Deleted.IsDeleted",
                "created_at": {"$toDate": "$Created.At"},
                "updated_at": {"$toDate": "$Revision.At"},
                "currency": "$Model.Currency",
                "price": "$Model.Price",
                "crossed_out_price": "$Model.CrossedOutPrice",
                "is_paid": {
                    "$gt": [
                        {
                            "$cond": {
                                "if": {"$isNumber": "$Model.Price"},
                                "then": "$Model.Price",
                                "else": {"$toDouble": "$Model.Price"}
                            }
                        },
                        0
                    ]
                }
            }
        }
    ]
    return pipeline

def mongo_patient_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$sort": {"Created.At": 1}},
        {"$project": {
            "patient_id": "$_id",
            "external_id": "$ExternalID",
            "name": "$PersonalData.FirstName",
            "surname": "$PersonalData.LastName",
            "date_of_birth": "$PersonalData.DateOfBirth",
            "gender": "$Gender",
            "organization_id": "$OrganizationID",
            "is_deleted": "$Deleted.Deleted",
            "created_at": {"$toDate": "$Created.At"},
            "updated_at": {"$toDate": "$Revision.UpdatedAt"}
        }}
    ]
    return pipeline

def mongo_user_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$project":{
            "user_id": "$_id",
            "user_name": "$PersonalData.FirstName",
            "user_lastname": "$PersonalData.LastName",
            "created_at": { "$toDate": "$Created.At"},
            "updated_at": { "$toDate": "$Revision.UpdatedAt"}
            }
        }
    ]
    return pipeline

def mongo_study_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$sort": {"Created.At": 1}},
        {
        "$project": {
            "study_id": "$_id",
            "study_type": "$Type",
            "organization_id": "$OrganizationID",
            "patient_id": "$PatientID",
            "billing_consumption_id": "$BillingConsumptionID",  
            "is_deleted": "$Deleted.Deleted",
            "deleted_at": {
                "$cond": {
                    "if": {"$eq": ["$Deleted.Deleted", True]},
                    "then": {"$toDate": "$Deleted.At"},
                    "else": None
                }
            },
            "deleted_by": "$Deleted.By",
            "created_at": { "$toDate": "$Created.At" },
            "created_by": "$Created.By",
            "updated_at": { "$toDate": "$Revision.UpdatedAt" }
            }
        }
    ]
    return pipeline

def mongo_analysis_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$sort": {"Created.At": 1}},
        {"$project": {
            "analysis_id": "$_id",
            "analysis_type": "$Type",
            "organization_id": "$OrganizationID",
            "patient_id": "$PatientID",
            "billing_consumption_id": "$BillingConsumptionID",  
            "was_opened": "$WasOpened",
      		"created_by": "$Created.By",
            "is_signed": "$Signature.Signed",
            "is_deleted": "$Deleted.Deleted",
      		"deleted_at": {
                "$cond": {
                    "if": {"$eq": ["$Deleted.Deleted", True]},
                    "then": {"$toDate": "$Deleted.At"},
                    "else": None
                }
            },
      		"deleted_by": "$Deleted.By",
            "created_at": { "$toDate": "$Created.At" },
            "updated_at": { "$toDate": "$Revision.UpdatedAt" }
            }
        }
    ]
    return pipeline

def mongo_analysis_source_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts}}},
        {"$sort": {"Created.At": 1}},
        {"$unwind": "$SourceStudyIDs"},
        {"$project": {
            "analysis_id": "$_id",
            "source_study_id": "$SourceStudyIDs",
            "created_at": { "$toDate": "$Created.At" },
            "updated_at": { "$toDate": "$Revision.UpdatedAt" }
            }
        }
    ]
    return pipeline

def mongo_analysis_sign_data(limit_date_ts):
    pipeline = [
        {"$match": {"Created.At": {"$gt": limit_date_ts},
                    "Signature.Signed": True}},
        {"$unwind": "$Signature.UserSignatures"},
        {
            "$project": {
            "analysis_id": "$_id",
            "signed_by": "$Signature.UserSignatures.UserID",
            "signed_name": "$Signature.UserSignatures.UserFirstName",
            "signed_lastname": "$Signature.UserSignatures.UserLastName",
            "created_at":  { "$toDate": "$Signature.UserSignatures.SignedAt"}
            }
        }
    ]
    return pipeline

def mongo_consumption(limit_date_ts):
    pipeline = [
        {"$match": {
            "Created.At": {"$gt": limit_date_ts}
            }
        },
        {"$project": {
                "id": "$_id",
                "is_confirmed": "$Confirmed.IsConfirmed",
                "is_rolled_back": "$RolledBack.IsRolledBack",
                "rolled_back_by": "$RolledBack.By",
                "rolled_back_at": {
                    "$cond": {
                        "if": {"$eq": ["$RolledBack.IsRolledBack", True]},
                        "then": {"$toDate": "$RolledBack.At"},
                        "else": None
                    }
                }
            }
        }
    ]
    return pipeline

def mongo_task(limit_date_ts):
    pipeline = [
        {"$match": {
            "Created.At": {"$gt": limit_date_ts},
            "PipelinesTasks._id": {"$ne": ""}
            }
        },
        {"$unwind":  "$PipelinesTasks"},
        {"$project": {
                "id": "$PipelinesTasks._id",
                "status": "$PipelinesTasks.Status",
                "error_code": "$PipelinesTasks.ErrorCode",
                "analysis_id": "$_id"
            }
        }
    ]
    return pipeline

def mongo_organization_participant(limit_date_ts):
    pipeline = [
        {"$match": {
            "Created.At": {"$gt": limit_date_ts},
            "UserRoles": {"$exists": True, "$not": {"$size": 0}}
            }
        },
        {"$unwind": "$UserRoles"},
        {"$match": {
            "UserRoles.UserID": {"$exists": True, "$ne": ""}
            }
        },
        {"$project": {
                "organization_id": "$_id",
                "userid": "$UserRoles.UserID",
                "email": "$UserRoles.PersonalData.Email",
                "firstname": {
                    "$ifNull": ["$UserRoles.PersonalData.FirstName", ""]
                },
                "lastname": {
                    "$ifNull": ["$UserRoles.PersonalData.LastName", ""]
                },
                "created_at": {"$toDate": "$UserRoles.CreatedAt"}
            }
        }
    ]
    return pipeline


def mongo_authentication(limit_date_ts):
    pipeline = [
        {"$match": {"UserID": {"$ne": None}}},
        {"$project": {
                "id": "$_id",
                "user_id": "$UserID",
                "created_at": {
                    "$toDate": "$CreatedAt"
                }
            }
        }
    ]
    return pipeline

#TRANSCRIPTOR QUERIES

def ts_dc_consultation_data(limit_date_ts):
    pipeline = pipeline = [
    {
        "$unwind": {
            "path": "$fragments",
            "preserveNullAndEmptyArrays": False
        }
    },
    {
        "$project": {
            "_id": 0,
            "id": "$_id",
            "user_id": "$integration.diagnocat_user_id",
            "organization_id": "$integration.diagnocat_org_id",
            "patient_id": "$integration.diagnocat_patient_id",
            "type": 1,
            "status": 1,
            "deletion": {
                "$ne": [
                    {"$ifNull": ["$deletion", None]},
                    None
                ]
            },
            "evaluation_overall_score": {
                "$ifNull": ["$evaluation_overall_score", None]
            },
            "created_at": 1,
            "updated_at": 1,
            "duration": "$fragments.audio.duration"
        }
    }
]

    return pipeline



def ts_dc_consultation_stage_score_data(limit_date_ts):
    pipeline = [
        {
            "$match": {
                "evaluation_ng.sections": {
                    "$exists": True,
                    "$type": "array"
                }
            }
        },
        {
            "$unwind": "$evaluation_ng.sections"
        },
        {
            "$project": {
                "_id": 0,
                "id": "$_id",
                "category": "$evaluation_ng.sections.category",
                "title": "$evaluation_ng.sections.title",
                "score": "$evaluation_ng.sections.score"
            }
        }
    ]

    return pipeline

'''
def ts_dc_llm_data():
    pipeline = [
        {
            "$project": {
                "_id": 1,
                "ai_model": "$openai_completion.model",
                "total_tokens": "$openai_completion.usage.total_tokens"
            }
        }
    ]

    return pipeline
'''