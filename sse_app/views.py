from django.http import StreamingHttpResponse
from django.shortcuts import render
import docker
def index(request):
    return render(request, 'sse_app/index.html')

def stream(request):
    def docker_log_stream():
        client = docker.from_env()
        try:
            container = client.containers.get("youthful_babbage") 
  

            for line in container.logs(stream=True, follow=True):
                yield f"data: {line.decode('utf-8').strip()}\n\n"

        except docker.errors.NotFound:
            yield "data: Error - container not found\n\n"
        except Exception as e:
            yield f"data: Exception - {str(e)}\n\n"

    return StreamingHttpResponse(docker_log_stream(), content_type='text/event-stream')
