import pandas as pd

def main():
    df = pd.read_csv(
        r"D:\7th_sem_AI_ML\Stream_Processing\Lab_EL\Demo1\data\loan_data.csv"
    )
    print(df.head())
    # Number of rows and columns
    df.shape


    # Data types and null values
    print(df.info())
    
    #Summary Statistics
    df.describe()


if __name__ == "__main__":
    main()
