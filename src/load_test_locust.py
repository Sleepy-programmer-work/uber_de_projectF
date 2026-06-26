from locust import HttpUser, task, between

class UberAppUser(HttpUser):
    # Wait between 1 and 3 seconds between tasks
    wait_time = between(1, 3)

    @task(1)
    def index_page(self):
        """Simulate a user visiting the home page."""
        self.client.get("/")

    @task(3)
    def book_ride(self):
        """Simulate a user booking a ride (which hits Azure Event Hub).
        This task is given a higher weight (3) as it represents the main load on our system.
        """
        self.client.get("/book", name="/book (Event Hub)")
