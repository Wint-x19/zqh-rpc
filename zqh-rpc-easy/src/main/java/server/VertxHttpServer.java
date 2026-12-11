package server;

import io.vertx.core.Vertx;

public class VertxHttpServer implements HttpServer {

    public void doStart(int port) {

        Vertx vertx = Vertx.vertx();

        io.vertx.core.http.HttpServer server = vertx.createHttpServer();



        // Attach the RPC HTTP handler to process incoming requests
        server.requestHandler(new HttpServerHandler());

        server.listen(port,result ->{
            if(result.succeeded()){
                System.out.println("Listening on port "+ port);
            }else{
                System.out.println("Failed to start server:"+result.cause());
            }
        });

    }
}
