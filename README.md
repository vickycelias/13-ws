# Workshop 13: Integrate API Data Sources

**“Unlock the Power of Your Data: From Raw APIs to Automated Pipelines”**

Many organisations rely on APIs to access valuable information, but manually handling these processes is time-consuming and prone to errors. This workshop will guide you through harnessing API data, from initial exploration to building robust, automated data pipelines.

The Jupyter Notebooks for this workshop cover key exercises in API interaction and data orchestration:

* **Morning Exercise:** `01_Companies_House_Exercise.ipynb`
* **Afternoon Exercise:** `02_Food_Standards_Exercise.ipynb`
* **Going Further:** `03_Going_Further_Orchestrate_with_Airflow.ipynb`

![architecture](images/API.drawio.png)

---

### **📚 Building on Your E-Learning**

Hopefully you have already completed the **DE5.1: 10.6 API data source integration best practice** module, where you learned:
- Why APIs are essential for modern data engineering
- Core API concepts including authentication, JSON responses, pagination, and rate limits  
- How APIs can replace manual data exports and enable AI integration

This workshop puts those concepts into practice. You'll move from understanding *what* APIs are to actually *building* production-ready data pipelines with real government APIs.

### **🔧 Before You Begin: Warm Up with the API Explorer**

Remember the API Explorer tool you used during the e-learning? Take a few minutes to revisit it and experiment with some API calls:

**[Open the API Explorer Tool](https://corndel-crypto.netlify.app/api-explorer)**

Try these warm-up activities:
- Make a few GET requests to different APIs
- Observe the JSON response structure
- Notice how changing endpoints affects the response
- Experiment with APIs that require authentication vs those that don't

This practical reminder can help you start the notebook exercises with a good feel of APIs before you start running and writing Python code to achieve similar results programmatically.

---

### **🕘 Duration**

* **Morning Session (01_Companies_House_Exercise)**: Focus on understanding API basics, authentication, making requests, inspecting responses, and flattening JSON data.
* **Lunch Break**
* **Afternoon Session (02_Food_Standards_Exercise)**: Apply learned skills to a new API (Food Standards Agency), explore its documentation, handle different API structures, and extract data for a specific use case.
* **Going Further (03_Going_Further_Orchestrate_with_Airflow)**: Introduction to Apache Airflow for orchestrating API data pipelines, setting up an Airflow environment, and adapting previous exercises into automated DAGs.

---

### **🎯 Workshop Objectives**

By the end of this workshop we hope you will:

1.  Understand the fundamentals of **interacting with web APIs** to retrieve data.
2.  Learn how to handle **API authentication** and make successful authenticated requests.
3.  Develop skills in in **inspecting and understanding JSON responses** from APIs.
4.  Learn a simple technique for **flattening nested JSON data** into tabular formats using Python and Pandas.
5.  Develop reusable Python functions to **extract data from APIs**, handling pagination and rate limits.
6.  Apply skills to **different APIs** (Companies House, Food Standards Agency) and adapt to their unique structures.
7.  Learn to **store extracted data** in formats suitable for data lakes and further analysis (e.g., Parquet in AWS S3).
8.  Be introduced to **data orchestration concepts** with Apache Airflow and understand how to automate data extraction tasks.

---

### **🛠 Workshop Hands-On Tasks**

The workshop is structured around three key Jupyter Notebook exercises:

* **Exercise 1 (Morning): Mastering the Companies House API**
    * Getting started with basic API calls.
    * Handling API authentication with keys.
    * Making successful API calls with parameters.
    * Inspecting API responses (status codes, content).
    * Exploring JSON structure visually and programmatically.
    * Flattening nested JSON data using `pandas.json_normalize`.
    * Building a comprehensive function to extract company data, handling pagination and rate limits.
    * Storing the extracted data in AWS S3 as a Parquet file.

* **Exercise 2 (Afternoon): Exploring the Food Standards Agency (FSA) API**
    * Investigating FSA API documentation and its specific requirements (headers, pagination).
    * Fetching reference data (e.g., authorities, business types).
    * Searching for food establishments based on criteria.
    * Visually and programmatically exploring the FSA API response structure.
    * Developing a function to extract food establishment data, including handling pagination and pre-processing nested geocode data.
    * Applying the extraction to a business use case (mapping food hygiene ratings).
    * Storing the FSA data in AWS S3.

* **Exercise 3 (Going Further): Orchestrating API Data Pipelines with Apache Airflow**
    * Understanding the role of orchestration and Apache Airflow.
    * Setting up an Airflow environment (installing providers, configuring `AIRFLOW_HOME`, database initialization, AWS connection).
    * Preparing and running a sample Airflow DAG (e.g., a simple weather pipeline).
    * Adapting the FSA API data extraction logic into a new Airflow DAG.
    * (Conceptual) Adapting the Companies House API data extraction logic into an Airflow DAG.

---

### **📌 Key Learning Points (Preview)**

* **API Interaction**: Making GET requests, handling authentication, and using parameters.
* **JSON Data Handling**: Parsing, inspecting, and flattening complex JSON.
* **Data Extraction Patterns**: Managing pagination and respecting API rate limits.
* **Data Transformation**: Using Pandas for data manipulation and preparation.
* **Cloud Storage**: Saving data to AWS S3 in efficient formats like Parquet.
* **Data Orchestration**: Introduction to automating data workflows with Apache Airflow.
* **Problem Solving**: Adapting data engineering techniques to different API structures and requirements.

---

### **Theme**

This workshop most supports the following Knowledge, Skills, and Behaviours (KSBs):

* **Data product deployment and evaluation (K17, S6):** Demonstrate how to systematically clean, validate and describe data at all stages of extract, transform and load, showing how combining disparate data sources and taking different approaches to data integration delivers value to an organisation.
* **Data product deployment and evaluation (K2, S9):** Demonstrates the use of tools and programming to query and manipulate data and implement automated validation checks, showing the methodologies used for moving data from one system to another for storage and handling.
* **Data product deployment and evaluation (K19, S16):** Explains how they have worked with structured, semi-structured and unstructured data, developing algorithms to extract from sources.
* **Data product design (K13, S4):** Demonstrates how they used security, scalability and governance when automating data pipelines using programming languages and data integration platforms with graphical user interfaces.
* **Data quality and performance (K18, S15):** Describes how they use data ingestion frameworks such as streaming, batching and on demand services to move data from one location to another in order to optimise data ingestion processes.