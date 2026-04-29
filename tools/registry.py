class ToolRegistry:
    """
    Manages all available tools for the agent.
    Provides methods to register tools and build the final tool list
    passed into the AgentSession.
    """
    def __init__(self):
        self._tools = {}

    def register(self, name: str, tool_callable):
        self._tools[name] = tool_callable

    def get_tool(self, name: str):
        return self._tools.get(name)

    def build_tool_list(self, enabled: list) -> list:
        """Return tool methods filtered by the enabled list. Empty list = all enabled."""
        if not enabled:
            return list(self._tools.values())
        return [self._tools[n] for n in enabled if n in self._tools]

# Global instance for the application
tool_registry = ToolRegistry()
