# Retail-Sales-Data-Pipeline

1. Create Catalog -
• retail_sales_pipeline

2. Ingest Dataset  -
• Catalog > Schema: default > Create Volume: retail_sales_volumr > Upload Dataset: retail sales data.csv

3. Configuration -
• Use Catalog
• Use Schema
• Use Volume

4. Bronze Layer -
• Read & Display Dataset
• Ingest Timestamp
• Add Source Information
• Check Schema
• Data Count
• Load Bronze Delta Table

5. Silver Layer -
• Read Bronze Delta Table
• Handling Missing Values
• De-Duplication
• Filtering Invalid Records
• Standardize Data Types
• Standardize Text
• Create Derived Columns
• Load Silver Delta Table

6. Gold Layer -
• Read Silver Delta Table
• Sales by Region
• Sales bt Category
• Sales by Segment
• Sales by Country
• Monthly Sales Trends
• Top 10 Products by Sales
• Profit by Region
• Ranking Products by Sales

7. Job Scheduling -
• Jobs & Pipeline > Create Job > Rename the Job > Name the Task > Schedule Accordingly > Run the Job
