"""Serve an agent through Photon from AgentOS, over a signed webhook, replying with PhotonTools.

Use this when AgentOS runs at a public HTTPS URL. The webhook route answers 204 before the
agent runs, so a restart can lose work in progress; use the event stream with a persistent
cursor store when work must resume after a restart.

The interface and the toolkit share one PhotonClient. When the agent calls send_message in
the conversation it is answering, the reply goes out from the receiving line, and the
interface does not send the final answer again.

Environment variables:
    PHOTON_PROJECT_ID       Project id from the Photon dashboard (pho_prj_...)
    PHOTON_API_KEY          Project API key (pho_sk_...)
    PHOTON_WEBHOOK_SECRET   Signing secret of the webhook destination (whsec_...)
    OPENAI_API_KEY

Setup:   In the Photon dashboard, add a webhook destination https://<your-host>/photon/webhook
         for message.received on API date 2026-07-01, the date the client below uses, and copy
         its signing secret into PHOTON_WEBHOOK_SECRET.
Install: pip install "agno-photon[agentos]" openai
Run:     python examples/agentos_webhook.py
"""

from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.models.openai import OpenAIResponses
from agno.os import AgentOS

from agno_photon import PhotonClient, PhotonTools
from agno_photon.agentos import PhotonInterface, WebhookTransport

# The Photon API date this code is written against. Photon never picks one for you.
client = PhotonClient(api_version="2026-07-01")

concierge = Agent(
    id="photon-concierge",
    name="Photon Concierge",
    model=OpenAIResponses(id="gpt-5.6-luna"),
    db=SqliteDb(id="photon-webhook-db", db_file="tmp/photon_webhook.db"),
    tools=[PhotonTools(client, include_tools=["send_message", "list_messages", "download_attachment"])],
    instructions=[
        "You answer text messages for a small bakery.",
        "When a question needs two separate answers, send them as two messages with send_message.",
    ],
    add_history_to_context=True,
)

agent_os = AgentOS(
    id="photon-webhook-os",
    agents=[concierge],
    interfaces=[PhotonInterface(agent=concierge, client=client, transport=WebhookTransport())],
)
app = agent_os.get_app()

if __name__ == "__main__":
    agent_os.serve(app=app)
