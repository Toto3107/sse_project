from django.http import StreamingHttpResponse, JsonResponse
from django.shortcuts import render
import docker
import time



#  Frontend index page
def index(request):
    return render(request, 'sse_app/index.html')


# API: List running containers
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





# STREAM: SSE logs from one container (used in  dropdown)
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


#  STREAM: SSE logs from all containers (auto detect)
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
                        yield f"data: New container detected: {container.name}\n\n"

                        for line in container.logs(stream=True, follow=True, tail=0):
                            yield f"data: [{container.name}] {line.decode().strip()}\n\n"

                time.sleep(5)

            except Exception as e:
                yield f"data: Error - {str(e)}\n\n"
                break

    return StreamingHttpResponse(stream_logs_from_all(), content_type="text/event-stream")


#  API: Dynamic logs fetcher for Postman 
def get_container_logs(request):
    client = docker.from_env()
    container_name = request.GET.get("name")
    tail_lines = int(request.GET.get("lines", 50))

    try:
        if container_name:
            # Return logs of a specific container
            container = client.containers.get(container_name)
            logs = container.logs(tail=tail_lines).decode().splitlines()
            return JsonResponse({
                "container": container.name,
                "log_count": len(logs),
                "logs": logs
            })
        else:
            # Return logs from all running containers
            containers = client.containers.list()
            all_logs = []
            for container in containers:
                logs = container.logs(tail=tail_lines).decode().splitlines()
                all_logs.append({
                    "container": container.name,
                    "log_count": len(logs),
                    "logs": logs
                })

            return JsonResponse({"containers": all_logs})

    except docker.errors.NotFound:
        return JsonResponse({"error": "Container not found"}, status=404)
    except Exception as e:
        return JsonResponse({"error": str(e)}, status=500)
