Welcome to the Read-PDF-from-S3-and-send-to-Salesforce wiki!

High-Level Architecture for Earnings Call Transcripts
PDF Upload: A new earnings call transcript PDF is uploaded to s3://earnings-call-transcripts-pdfs.
Extraction & Enrichment: An AWS Lambda function is triggered.
It uses AWS Textract to extract the raw text from the PDF.
It uses Regular Expressions to find and parse key metadata (Company, Ticker, Date, Fiscal Quarter).
It uses AWS Comprehend to perform sentiment analysis on the entire transcript.
It structures all this enriched data into a CSV format.
Staging: The Lambda saves the new, structured CSV to s3://earnings-call-structured-csvs.
Ingestion & Modeling: A Salesforce Data Cloud S3 Data Stream ingests the CSV. The data is then mapped to a custom Earnings Call Data Model Object (DMO) and related to the Account DMO.
Step-by-Step Breakdown
Part 1: AWS Setup (The Intelligent ETL)
Step 1: Create Your S3 Buckets

earnings-call-transcripts-pdfs: For the raw PDF files.
earnings-call-structured-csvs: For the processed CSVs ready for Data Cloud.
Step 2: Set up the AWS Lambda Function

This function is the brain of the operation.

Create a Lambda Function:

Go to the AWS Lambda console.
Function Name: ProcessEarningsCallTranscript
Runtime: Python 3.11+
Permissions: When creating the function, it will create a new IAM role. We need to add more permissions to this role.
Configure IAM Permissions:

Navigate to the IAM console and find the role created for your Lambda function.
Attach policies that grant it permission to:
Read from the earnings-call-transcripts-pdfs bucket (s3:GetObject).
Write to the earnings-call-structured-csvs bucket (s3:PutObject).
Execute AWS Textract operations (textract:StartDocumentTextDetection, textract:GetDocumentTextDetection).
Execute AWS Comprehend operations (comprehend:DetectSentiment).
Add the S3 Trigger:

Configure a trigger from the earnings-call-transcripts-pdfs bucket for the s3:ObjectCreated:Put event, with a .pdf suffix.
Step 3: Write the Lambda Function Code

This code is now tailored for transcripts. The key changes are in the process_transcript_text function, which now uses regex for metadata extraction and Comprehend for sentiment analysis.

Here is the complete code for the function.

python
 Show full code block 
# c:\Users\Aishu\Downloads\lambda_function.py
import json
import boto3
import csv
import io
import time
import re
import urllib.parse

# Initialize AWS clients
s3_client = boto3.client('s3')
textract_client = boto3.client('textract')
comprehend_client = boto3.client('comprehend')

# --- Configuration ---
DESTINATION_BUCKET = 'earnings-call-structured-csvs' 

def lambda_handler(event, context):
    # Get the bucket and key from the S3 event
    source_bucket = event['Records'][0]['s3']['bucket']['name']
    source_key = urllib.parse.unquote_plus(event['Records'][0]['s3']['object']['key'], encoding='utf-8')
    
    print(f"Processing transcript: s3://{source_bucket}/{source_key}")

    try:
        # 1. Start and wait for the Textract job to get raw text
        raw_text = get_text_from_pdf(source_bucket, source_key)
        if not raw_text:
            print("Textract did not return any text.")
            return {'status': 'FAILED', 'reason': 'No text found in PDF'}

        # 2. Process the text to extract structured data and sentiment
        # THIS IS THE CUSTOMIZED PART FOR EARNINGS CALLS
        extracted_data = process_transcript_text(raw_text)

        # 3. Convert the structured data to a CSV file in memory
        if not extracted_data:
            print("Could not extract required data from the transcript.")
            return {'status': 'SKIPPED', 'reason': 'Parsing failed'}
            
        # We expect a list containing a single dictionary for the whole transcript
        output_csv_string = create_csv_from_data([extracted_data])
        
        # 4. Upload the CSV to the destination S3 bucket
        destination_key = f"processed/{source_key.replace('.pdf', '.csv')}"
        s3_client.put_object(
            Bucket=DESTINATION_BUCKET,
            Key=destination_key,
            Body=output_csv_string,
            ContentType='text/csv'
        )
        
        print(f"Successfully created enriched CSV: s3://{DESTINATION_BUCKET}/{destination_key}")
        return {'status': 'SUCCESS'}

    except Exception as e:
        print(f"Error processing file {source_key}: {str(e)}")
        raise e

def get_text_from_pdf(bucket, key):
    """Starts a Textract job and returns the full text of the document."""
    response = textract_client.start_document_text_detection(
        DocumentLocation={'S3Object': {'Bucket': bucket, 'Name': key}}
    )
    job_id = response['JobId']
    print(f"Started Textract Job with ID: {job_id}")
    
    # Poll for job completion
    max_retries = 20
    for i in range(max_retries):
        time.sleep(5)
        job_status_response = textract_client.get_document_text_detection(JobId=job_id)
        status = job_status_response['JobStatus']
        print(f"Job status: {status}")
        if status in ['SUCCEEDED', 'FAILED']:
            if status == 'SUCCEEDED':
                # Get all pages of results
                full_text = ""
                paginator = textract_client.get_paginator('get_document_text_detection')
                page_iterator = paginator.paginate(JobId=job_id)
                for page in page_iterator:
                    for item in page['Blocks']:
                        if item['BlockType'] == 'LINE':
                            full_text += item['Text'] + '\n'
                return full_text
            else:
                return None
    return None

def process_transcript_text(text):
    """
    CUSTOMIZABLE: Parses transcript text for metadata and runs sentiment analysis.
    """
    data = {
        'company_name': None,
        'ticker_symbol': None,
        'call_date': None,
        'fiscal_period': None,
        'overall_sentiment': None,
        'sentiment_score_positive': None,
        'sentiment_score_negative': None,
        'sentiment_score_neutral': None,
        'transcript_text': text[:4999] # Comprehend has a 5000 byte limit per call
    }

    # --- Metadata Extraction using Regular Expressions (EXAMPLES) ---
    # These patterns are examples and MUST be tuned for your specific PDF formats.
    
    # Example: "Company Name Inc. (TICK) Q4 2023 Earnings Call"
    match = re.search(r"^(.*?) \(([A-Z]{1,5})\) (Q[1-4] \d{4}) Earnings Call", text, re.IGNORECASE)
    if match:
        data['company_name'] = match.group(1).strip()
        data['ticker_symbol'] = match.group(2).strip()
        data['fiscal_period'] = match.group(3).strip()

    # Example: "October 26, 2023"
    match = re.search(r"(January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4}", text)
    if match:
        data['call_date'] = match.group(0)

    # --- Sentiment Analysis using AWS Comprehend ---
    try:
        sentiment_response = comprehend_client.detect_sentiment(
            Text=data['transcript_text'],
            LanguageCode='en'
        )
        data['overall_sentiment'] = sentiment_response['Sentiment']
        data['sentiment_score_positive'] = sentiment_response['SentimentScore']['Positive']
        data['sentiment_score_negative'] = sentiment_response['SentimentScore']['Negative']
        data['sentiment_score_neutral'] = sentiment_response['SentimentScore']['Neutral']
        print(f"Detected Sentiment: {data['overall_sentiment']}")
    except Exception as e:
        print(f"Could not run sentiment analysis: {e}")

    return data

def create_csv_from_data(data_list):
    """Creates a CSV formatted string from a list of dictionaries."""
    if not data_list:
        return ""
    output = io.StringIO()
    headers = data_list[0].keys()
    writer = csv.DictWriter(output, fieldnames=headers)
    writer.writeheader()
    writer.writerows(data_list)
    return output.getvalue()
Part 2: Salesforce Data Cloud Setup (Ingestion and Modeling)
Now, let's configure Data Cloud to use this rich, structured data.

Step 4: Create a Custom Data Model Object (DMO)

First, we need a place in the Data Cloud model to store this new data.

In Data Cloud, go to the Data Model tab.
Click New.
Object Label: Earnings Call Transcript
Object API Name: EarningsCallTranscript__dlm
Category: Profile
Click Save.
Now, add fields to your new DMO that match the data you're extracting. Click New Field for each:
Company Name (Text)
Ticker Symbol (Text) -> Mark this as a potential identifier for relating to Accounts.
Call Date (Date)
Fiscal Period (Text)
Overall Sentiment (Text)
Sentiment Score Positive (Number)
Transcript Text (Text)
...and so on for all your CSV columns.
Step 5: Create and Map the S3 Data Stream

Go to Data Streams, click New, and select Amazon S3.
Configure the connector to point to your earnings-call-structured-csvs bucket and the processed/ directory.
On the configuration screen:
Data Stream Name: S3 Earnings Call Ingestion
Data Lake Object Name: EarningsCallTranscript_DLO
Category: Profile
Primary Key: Choose a field that will be unique, like a combination of Ticker and Call Date, or create a unique ID in your Lambda. For simplicity, you can start with Ticker Symbol if you only have one transcript per company per run.
Deploy the stream. After it runs once, it will create the DLO.
Go to the Data Mappings section of your new stream.
Map your source DLO (EarningsCallTranscript_DLO) to your new target DMO (EarningsCallTranscript__dlm). The field names should match closely, making this step straightforward.
Step 6: Create a Relationship to the Account DMO

This is where you unlock powerful insights. By linking the transcript data to your customer accounts, you can run segments and analytics based on earnings call sentiment.

In the Data Model tab, find your EarningsCallTranscript__dlm DMO.
Go to the Relationships section and click New.
Relate to: Account
Relationship Cardinality: Many to One (Many transcripts can relate to one Account).
Join Key:
On your EarningsCallTranscript__dlm, select the Ticker Symbol field.
On the Account DMO, select its corresponding Ticker Symbol field.
Save the relationship.
Your pipeline is now complete! When a new transcript PDF lands in S3, it will be automatically processed, enriched with sentiment and metadata, and ingested into a DMO in Data Cloud that is directly linked to your Account records.
