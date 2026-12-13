# Change Data Management Service (CDMS) Architecture

## 1. What's Change Data Management Service (CDMS)

The *Data Change Management Service (CDMS)* is a system that retrieves data from Vietful's API without causing duplicate data entry or overwriting existing information with new data.

The system is built on the Apache Kafka platform for message management, ensuring high throughput, fault tolerance, and stability even in the event of a failure. It integrates Redis for temporary data storage (caching), supports user authentication via JWT, and performs whitelisting checks for webhooks. Amazon S3 is used to store client files, as well as uploaded files containing error information returned to them. Furthermore, a unique identifier `request_uuid` is used to track the processing lifecycle of each individual request.

![CDMS Architecture Diagram](./docs/images/Architecture.drawio.png)


## 2. Components within the system
### 2.1 Mock Vietful Service
The Vietful mock service is a mock API that uses the `Faker` library to generate sample data for testing data structures, based on Vietful's technical documentation. Because Vietful's product API lacks an `updated_at` field, making it impossible to determine if a product is the latest version, I added a `version` field to the data each time it's retrieved, with the value set to the current system date and time.


### 2.2 Schedule Worker
Schedule Worker is a cron task designed to execute according to a specific schedule. It automatically calls the product API, uses pagination to iterate through and retrieve the entire dataset. Each API call retrieves up to 100 product records; the worker then creates a message containing these 100 records, along with a timestamp of the successful retrieval and a unique identifier (`request_uuid`), and publishes this message to a Kafka topic named `SCHEDULE`. Additionally, all operations are logged.

### 2.3 Excel Upload API
The Excel Upload API allows users to upload product information to the system via an Excel file. First, the API authenticates the client's JWT to ensure it hasn't expired and that the client has the necessary permissions. If authentication fails, an error message is returned to the client. After successful authentication, the API uploads the Excel file to a temporary directory (`tmp`) and verifies that the file structure complies with the established requirements. If the structure is invalid, the file is not saved to S3; if valid, the file is stored on S3 with the filename `client_id-uuid`. The API then generates a message with the subject `EXCEL` containing the path to the file stored on S3 and the `request_uuid`. It also logs the activity.

### 2.4 Webhook API (`HOOK`)
The Webhook API allows external services to send product information to the system for updates. First, the system verifies whether the request's IP address is on Redis' whitelist and checks if the provided token matches a token registered for that specific IP address. If these checks fail, an error is returned to the calling service. Otherwise, the Webhook API validates the content of the request body. If the validation fails, an error is returned to the service; if successful, the system groups 100 products into a single message assigned a subject named `HOOK` and a timestamp based version of the request and sends it to Kafka. This process is then logged.

### 2.5 Apache Kafka
Apache Kafka is used to manage messages sent to consumers (SCHEDULE, HOOK, Excel) for further processing and updating product information in the database. It also manages the DeadLetter queue when errors occur, supporting error investigation and resolution.

### 2.6 Consumers
#### *** 2.6.1 SCHEDULE ***
##### Step 1. 
The scheduled consumer will separate the product list in the Kafka message into individual product information, then create two new fields: `version` (the time included in the message) and `data_hash` (the encoded product information).

##### Step 2. 
Create the SQL database in batches.

If the product `partnerSKU` does not exist, add the new product.

If the product `partnerSKU` already exists, update only if `version` is less than `datetime` and `data_hash` is different from the new encoded product information. (Note that this will clock the transaction on the row, forcing other requests to wait to commit or rollback, and you should set a timeout for PostgreSQL)

If the update/add process fails, it will retry 3 times. If all 3 attempts fail, it will log the process, copy the message to the error folder, skip SCHEDULE the message and copy it to a deadletter. then email it to the maintainer.


#### *** 2.6.2 EXCEL ***
##### Step 1. 
The Excel Consumer will read the S3 file link in the Kafka message and check if the row content is in the correct format. If not, it will create a `uuid`-error.csv file containing the faulty rows and the original errors. Rows without errors will be carried over to Step 2.

##### Step 2. 
Group a maximum of 100 product rows to create a bulk SQL query to update the product into the database. 

If the product `partnerSKU` does not exist, add a new product.

If the product `partnerSKU` already exists, only update if `version` is less than `datetime` and `data_hash` is different from the newly encoded product information. (Note that this will clock the transaction on the row, forcing other requests to wait to commit or rollback, and you should set a timeout for PostgreSQL)

If the update/add process fails, the system will retry 3 times. If all 3 attempts fail, the system will log the process, copy the product rows to the `uuid`-error.csv file along with the error, ignore the EXCEL message and copy it to the deadletter queue, then email the maintainer, email the client with the error file attached.


#### *** 2.6.3 HOOK ***
##### Step 1. 
The hook consumer will separate the product list in the Kafka message into individual product information, then create two new fields: `version` (the time included in the message) and `data_hash` (the encoded product information).

##### Step 2. 
Create the SQL database in batches.

If the product `partnerSKU` does not exist, add the new product.

If the product `partnerSKU` already exists, update only if `version` is less than `datetime` and `data_hash` is different from the new encoded product information. (Note that this will clock the transaction on the row, forcing other requests to wait to commit or rollback, and you should set a timeout for PostgreSQL)

If the update/add process fails, it will retry 3 times. If all 3 attempts fail, it will log the process, copy the message to the error folder, skip HOOK the message and copy it to a deadletter. then email it to the maintainer.


### 2.7 Redis
Redis is used to store user JWT data and whitelist IP addresses, as well as tokens for services registered via webhooks.
### 2.8 S3 Storage
S3 Storage is used to store information about files uploaded from the client and error files.
### 2.9 PostgreSQL
PostgreSQL is used to store information such as `partnerSKU`, `version`, `data_hash`, and other product information, as well as a list of email managers so that in the event of a system failure, data will be automatically sent to those email addresses.
### 2.10 Logs & Email
Logging is used to export information to history files, allowing developers to query and find the root cause of errors.
Email is the mail service used to send emails.

## 3. Process Flow Diagram

![CDMS Process Flow Diagram](./docs/images/kSynerX.drawio.png)

## 4. Why choose this approach?
- Kafka was chosen for its error recovery capabilities and future scalability. Message information can be tracked as needed because messages are not deleted after commit, unlike other message queues.

- Redis was not chosen to store product information because the number of products is unpredictable, and too many would lead to memory issues.

- Why create time-based versions? Because it's impossible to determine the latest version of a product, we are forced to use data retrieval time, hook request creation time, and Excel file upload time.