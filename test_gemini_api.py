"""
Test script to verify Gemini API key and connectivity
"""
import json
import requests

# Load API key from config
with open('config.json', 'r') as f:
    config = json.load(f)
    api_key = config.get('gemini_api_key')

print("="*60)
print("Gemini API Key Test")
print("="*60)
print(f"API Key: {api_key[:10]}...{api_key[-10:] if len(api_key) > 20 else api_key}")
print(f"Key Length: {len(api_key)}")
print(f"Expected format: AIzaSy... (39 chars)")
print()

# Test the API endpoint
url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent?key={api_key}"

payload = {
    "contents": [{
        "parts": [{"text": "Hello, respond with 'API working!' if you can read this."}]
    }]
}

print("Testing API endpoint...")
print(f"URL: {url[:80]}...")
print()

try:
    # First, list available models
    print("Step 1: Checking available models...")
    list_url = f"https://generativelanguage.googleapis.com/v1beta/models?key={api_key}"
    list_response = requests.get(list_url, timeout=10)
    
    if list_response.status_code == 200:
        models = list_response.json()
        print("✅ Available models:")
        if 'models' in models:
            for model in models['models']:
                model_name = model.get('name', 'Unknown')
                supported = model.get('supportedGenerationMethods', [])
                print(f"  - {model_name}: {supported}")
        print()
    else:
        print(f"❌ Could not list models: {list_response.status_code}")
        print(f"Response: {list_response.text[:500]}")
        print()
    
    # Now test the generateContent endpoint
    print("Step 2: Testing generateContent with gemini-pro...")
    response = requests.post(url, json=payload, timeout=10)
    print(f"Status Code: {response.status_code}")
    print()
    
    if response.status_code == 200:
        result = response.json()
        print("✅ SUCCESS! API is working!")
        print(f"Response: {result}")
    else:
        print("❌ ERROR! API request failed")
        print(f"Response Text: {response.text[:500]}")
        
except Exception as e:
    print(f"❌ EXCEPTION: {e}")

print()
print("="*60)
print("Instructions to get a valid API key:")
print("="*60)
print("1. Visit: https://aistudio.google.com/apikey")
print("2. Sign in with your Google account")
print("3. Click 'Create API key' or 'Get API key'")
print("4. Copy the key (should start with 'AIzaSy...')")
print("5. Update config.json with the new key")
print("="*60)
