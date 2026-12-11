package com.example;


import anntation.EnableRpc;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@EnableRpc(needServer = false)
public class ExampleSpringbootConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ExampleSpringbootConsumerApplication.class, args);
    }

    /** 启动后执行一次真实 RPC，方便根据控制台输出验证示例。 */
    @Bean
    CommandLineRunner rpcDemoRunner(ExampleServiceImpl exampleService) {
        return args -> exampleService.test();
    }

}
