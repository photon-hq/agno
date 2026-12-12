"""Serve an agent through Photon from AgentOS, over the event stream.

The default transport connects out to Photon's event stream when AgentOS starts, so this
runs on a laptop without a public URL or a tunnel. Each conversation is one session
(session_id = Photon space id) and each sender is one user (user_id = Photon user id), so
the agent remembers the conversation. Images in the message reach the agent as images.

Environment variables:
    PHOTON_PROJECT_ID   Project id from the Photon dashboard (pho_prj_...)
    PHOTON_API_KEY      Project API key (pho_sk_...)
    OPENAI_API_KEY

Install: pip install "agno-photon[agentos]" openai
Run:     python examples/agentos_stream.py
Try:     Text your Photon line "Remember that my project is Cedar", then "What is my project?"
"""

from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.models.openai import OpenAIResponses
from agno.os import AgentOS

from agno_photon import PhotonClient
from agno_photon.agentos import PhotonInterface

# The Photon API date this code is written against. Photon never picks one for you.
client = PhotonClient(api_version="2026-07-01")

assistant = Agent(
    id="photon-assistant",
    name="Photon Assistant",
    model=OpenAIResponses(id="gpt-5.6-luna"),
    db=SqliteDb(id="photon-stream-db", db_file="tmp/photon_stream.db"),
    instructions=[
        "You are a helpful assistant answering text messages.",
        "Keep replies short and plain: no markdown, no headings.",
    ],
    add_history_to_context=True,
    num_history_runs=5,
)

agent_os = AgentOS(
    id="photon-stream-os",
    description="AgentOS answering messages sent to a Photon line.",
    agents=[assistant],
    interfaces=[PhotonInterface(agent=assistant, client=client)],
)
app = agent_os.get_app()

if __name__ == "__main__":
    agent_os.serve(app=app)
