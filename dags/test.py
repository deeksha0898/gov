import requests

url = "https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=SPY&outputsize=compact&apikey=EVYFPVL5W4HJEVM5"
resp = requests.get(url)
data = resp.json()
print(list(data.keys()))
print(str(data)[:500])