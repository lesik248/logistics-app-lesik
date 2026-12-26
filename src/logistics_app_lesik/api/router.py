from fastapi import FastAPI

app = FastAPI()

@app.post(path='/sessions')
def open_session():
    pass