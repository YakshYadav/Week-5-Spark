# Celebal Technologies – Week 5 Assessment
**Name:** Yaksh Yadav
**Topic:** Apache Spark Fundamentals

---

## What is this assignment about?
This is Week 5 of the Celebal Technologies internship program.
The topic is Apache Spark — how to clean, transform, and analyze data using PySpark DataFrames.

---

## Files in this submission

| File | What it is |
|---|---|
| `Celebal_Week5_Spark_Assessment_Yaksh_Yadav.docx` | Main answer document — all 15 questions with code, output and insights |
| `spark_week5_superstore.py` | The actual PySpark code that was run to get the results |
| `Superstore_messy.csv` | The dataset used for all the queries |
| `README.md` | This file — explains what everything is |

---

## Dataset Used
**Sample - Superstore.csv**
- 9,994 rows of real retail order data
- 21 columns: Order ID, Region, Category, Sales, Quantity, Customer Name, City, Ship Mode, etc.
- A slightly modified version called `Superstore_messy.csv` was created with 15 duplicate rows and a few null values added — this was done to properly demonstrate the data cleaning steps asked in the questions.

---

## Questions Covered (Q1 to Q15)

| Q No. | Topic |
|---|---|
| Q1 | Limitations of MapReduce vs Spark |
| Q2 | In-memory computing for ML algorithms |
| Q3 | Removing duplicate rows using dropDuplicates() |
| Q4 | Filtering by Region and groupBy average Sales |
| Q5 | na.drop() vs na.fill() — handling null values |
| Q6 | Count of records per City where count > 100 |
| Q7 | How DataFrame immutability works during cleaning |
| Q8 | Filtering with multiple conditions (range + category) |
| Q9 | Why handle nulls before doing sum/avg |
| Q10 | Casting a column type and renaming it |
| Q11 | What is Shuffle and why groupBy is a wide transformation |
| Q12 | Remove rows where email is null OR username is empty |
| Q13 | Using .agg() for min, max and mean together |
| Q14 | Risk of inferSchema=True with messy date formats |
| Q15 | Final pipeline: dedupe → fill nulls → total revenue by Region |

---

## How to run the code
1. Make sure Python and PySpark are installed
2. Keep `spark_week5_superstore.py` and `Superstore_messy.csv` in the same folder
3. Open terminal and run:
```
python3 spark_week5_superstore.py
```
4. Results will print in the terminal

---

## Tools Used
- Python 3
- PySpark (Apache Spark)
- Dataset: Sample - Superstore.csv

---

*Submitted by: Yaksh Yadav — Celebal Technologies Week 5 Assessment*
