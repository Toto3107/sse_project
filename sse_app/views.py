from django.http import StreamingHttpResponse
from django.shortcuts import render
import docker
import threading 
import time 
from django.http import JsonResponse

def list_containers(request):
    client = docker.from_env()
    containers = client.containers.list()

    container_data = []
    for c in containers:
        container_data.append({
            "id": c.id[:12],
            "name": c.name,
            "image": c.image.tags[0] if c.image.tags else "untagged",
            "status": c.status,
            "ports": c.attrs['NetworkSettings']['Ports'],
            "created": c.attrs['Created']
        })

    return JsonResponse({"containers": container_data})   
    
def index(request):
    return render(request, 'sse_app/index.html')

def stream_container_logs(request, container_name):
    client = docker.from_env()

    def log_stream():
        try:
            container = client.containers.get(container_name)
            for line in container.logs(stream=True, follow=True, tail=0):
                yield f"data: [{container.name}] {line.decode().strip()}\n\n"
        except Exception as e:
            yield f"data: Error - {str(e)}\n\n"

    return StreamingHttpResponse(log_stream(), content_type='text/event-stream')    

def stream(request):
    client = docker.from_env()

    def stream_logs_from_all():
        seen = set()

        while True:
            try:
                current_containers = client.containers.list()

                for container in current_containers:
                    if container.id not in seen:
                        seen.add(container.id)
                        yield f"data:  New container detected: {container.name}\n\n"

                        for line in container.logs(stream=True, follow=True, tail=0):
                            yield f"data: [{container.name}] {line.decode().strip()}\n\n"

                time.sleep(5)  # check for new containers every 5 seconds

            except Exception as e:
                yield f"data: Error - {str(e)}\n\n"
                break

    return StreamingHttpResponse(stream_logs_from_all(), content_type="text/event-stream")

