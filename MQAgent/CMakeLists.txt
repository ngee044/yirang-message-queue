find_package(nlohmann_json CONFIG REQUIRED)

add_library(MQAgentLib STATIC
	AgentCore/AgentConfigurations.cpp
	AgentCore/AgentEventQueue.cpp
	AgentCore/AgentLoop.cpp
	AgentCore/AnthropicProvider.cpp
	AgentCore/CircuitBreaker.cpp
	AgentCore/DetectionRules.cpp
	AgentCore/EventConsumer.cpp
	AgentCore/MqClient.cpp
	AgentCore/MqTools.cpp
	AgentCore/QueueWatcher.cpp
	AgentCore/ReportWriter.cpp
	AgentCore/ScriptedProvider.cpp
	AgentCore/ToolRegistry.cpp
	AgentCore/Transcript.cpp
)
target_compile_features(MQAgentLib PUBLIC cxx_std_23)
target_include_directories(MQAgentLib PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/AgentCore")
target_link_libraries(MQAgentLib PUBLIC MailboxClient ThreadPool Utilities nlohmann_json::nlohmann_json)

add_executable(yirangmq-agent main.cpp)
target_link_libraries(yirangmq-agent PRIVATE MQAgentLib)
foreach(RESOURCE_FILE IN ITEMS agent_configuration.json agent_system_prompt.md)
	configure_file(${RESOURCE_FILE} ${CMAKE_RUNTIME_OUTPUT_DIRECTORY}/${RESOURCE_FILE} COPYONLY)
endforeach()
