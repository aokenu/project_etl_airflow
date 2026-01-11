import requests



def extract_transactions(api_url: str) -> list:
    response = requests.get(api_url, timeout=30)
    response.raise_for_status()
    return response.json()


