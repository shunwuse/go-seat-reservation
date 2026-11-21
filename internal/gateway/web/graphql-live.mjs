export const graphqlSocketProtocol = "graphql-transport-ws";
const operationId = "seat-changes";
const query = `subscription($sessionId: ID!) {
  seatChanges(sessionId: $sessionId) { sessionId }
}`;

// gqlgen handles the server protocol. The browser still has to negotiate,
// subscribe again on every socket, and interpret GraphQL protocol frames.
export function subscriptionProtocol(socket, sessionId) {
  let acknowledged = false;
  const send = message => socket.send(JSON.stringify(message));

  return {
    open() {
      if (socket.protocol !== graphqlSocketProtocol) {
        socket.close();
        return;
      }
      send({ type: "connection_init" });
    },
    invalidates(message) {
      if (message?.type === "ping") {
        send({ type: "pong", payload: message.payload });
      } else if (message?.type === "connection_ack" && !acknowledged) {
        acknowledged = true;
        send({ id: operationId, type: "subscribe", payload: { query, variables: { sessionId } } });
      } else if (message?.id === operationId) {
        if (message.type === "error" || message.type === "complete" || message.payload?.errors?.length) {
          socket.close();
          return false;
        }

        return acknowledged && message.type === "next" && message.payload?.data?.seatChanges?.sessionId === sessionId;
      }

      return false;
    },
  };
}
