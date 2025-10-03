# Code for ETL operations on Country-GDP data
from io import StringIO
import requests
from bs4 import BeautifulSoup
import pandas as pd
import sqlite3
from datetime import datetime
from icecream import ic

# Step 0 Maintainign a log File
# This step records logs during ETL, but it is not necessary in every ETL pipeline.

def log_progress(messege):
     """This function logs the mentioned message of a given stage of the
    code execution to a log file. Function returns nothing"""
     
     with open('./logs/code_log.txt', 'a') as f:
          f.write(f"{datetime.now()}: {messege}\n")    

# Step 1 Extract
 
def extract(url, table_attribs):
     """ This function aims to extract the required
    information from the website and save it to a data frame. The
    function returns the data frame for further processing. """
     
     soup = BeautifulSoup(requests.get(url).text, "html.parser")
     table = soup.find("span",string=table_attribs).find_next("table")
     df = pd.read_html(StringIO(str(table)))[0]

     log_progress("Data extraction complete. Initiating Transform process")
      
     return df

     
# Step 2 Transform

def transform(df, csv_path):

     """ This function accesses the CSV file for exchange rate
      information, and adds three columns to the data frame, each
      containing the transformed version of Market Cap column to
      respective currencies"""

     exchange_rate = pd.read_csv(csv_path, index_col=0).to_dict()["Rate"]

     df["Market cap (EUR)"] = round(df["Market cap (US$ billion)"] * exchange_rate["EUR"], 2) 
     df["Market cap (GBP)"] = round(df["Market cap (US$ billion)"] * exchange_rate["GBP"], 2) 
     df["Market cap (INR)"] = round(df["Market cap (US$ billion)"] * exchange_rate["INR"], 2) 

     log_progress('Data transformation complete. Initiating Loading process')

     return df


# Step 3 Load

def load_to_csc(df, output_path):
      """ This function saves the final data frame as a CSV file in
      the provided path. Function returns nothing."""

      df.to_csv(output_path)

      return df 

# Loading to SQL

def load_to_db(df, sql_connection, table_name):
     """ This function saves the final data frame to a database
    table with the provided name. Function returns nothing."""
      
     df.to_sql(table_name, sql_connection, if_exists="replace", index=False)
     log_progress('Data loaded to Database as a table, Executing queries')


def run_query(query_statement, sql_connection):
     """ This function runs the query on the database table and
    prints the output on the terminal. Function returns nothing. """
     
     cursor = sql_connection.cursor()
     cursor.execute(query_statement)
     result = cursor.fetchall()

     log_progress('Process Complete')
     return result


# Executing Pipeline

if __name__ == "__main__":
     url =("https://web.archive.org/web/20230908091635/https://en.wikipedia.org/wiki/List_of_largest_banks")
     table_attribs = ( "By market capitalization")
     df = extract (url, table_attribs)
     print(df)

     csv_path = './input/exchange_rate.csv'
     df= transform(df , csv_path)
     print(df)

     output_path = ('./output/Largest_banks_data.csv')
     df = load_to_csc(df, output_path)

     
     database_name = './output/Banks.db'
     table_name = 'Largest_banks'
     with sqlite3.connect(database_name) as conn:
          load_to_db(df, conn , table_name)

     ic(run_query("select * from Largest_banks", conn))
     ic(run_query('select AVG("Market cap (EUR)") From Largest_banks', conn))
     ic(run_query('SELECT "Bank name" FROM Largest_banks LIMIT 5', conn))
