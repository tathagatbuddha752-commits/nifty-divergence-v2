@echo off
python -m venv .venv
call .venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt
if not exist .env copy .env.example .env
echo Edit backend\.env with your own Kotak API credentials and current option instrument tokens.
echo Then run: uvicorn main:app --host 0.0.0.0 --port 8000
cmd /k
