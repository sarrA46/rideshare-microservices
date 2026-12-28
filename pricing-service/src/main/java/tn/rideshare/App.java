package tn.rideshare;
import java.time.Instant;
import java.util.*;
import jakarta.persistence.*;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.amqp.core.*;
import org.springframework.amqp.core.Queue;
import org.springframework.data.jpa.repository.Query;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.*;
import org.springframework.data.jpa.repository.*;
import org.springframework.data.repository.query.Param;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
public class App { public static void main(String[] a){ SpringApplication.run(App.class,a); } }

record Event(String eventId,String type,int version,String occurredAt,Map<String,Object> payload){
  static Event of(String type,Map<String,Object> p){ return new Event(UUID.randomUUID().toString(),type,1,Instant.now().toString(),p); }
  long num(String k){ return ((Number)payload.get(k)).longValue(); }
}
@Entity class Processed { @Id String eventId; Processed(){} Processed(String id){eventId=id;} }
interface ProcessedRepo extends JpaRepository<Processed,String>{}

@Configuration class Rabbit {
  @Bean MessageConverter converter(){ return new Jackson2JsonMessageConverter(); }
  @Bean Declarables topology(){
    var ex=new TopicExchange("shop.events"); var dlx=new TopicExchange("shop.dlx"); var dlq=new Queue("shop.dlq");
    var all=new ArrayList<Declarable>(List.of(ex,dlx,dlq,BindingBuilder.bind(dlq).to(dlx).with("#")));
    add(all,ex,"pricing.rides","ride.requested","ride.completed","driver.unavailable");
    return new Declarables(all);
  }
  private void add(List<Declarable> all,TopicExchange ex,String name,String... keys){
    var q=QueueBuilder.durable(name).deadLetterExchange("shop.dlx").build(); all.add(q);
    for(var k:keys) all.add(BindingBuilder.bind(q).to(ex).with(k));
  }
}

@Entity class Demand { @Id public Long rideId; public boolean open; Demand(){} Demand(Long id,boolean o){rideId=id;open=o;} }
interface DemandRepo extends JpaRepository<Demand,Long>{ long countByOpenTrue(); }
@RestController class PriceApi {
  private final DemandRepo demand; PriceApi(DemandRepo d){demand=d;}
  @GetMapping("/api/v1/pricing") Map<String,Object> price(){
    long n=demand.countByOpenTrue(); return Map.of("openRides",n,"multiplier",Math.min(3.0,1+n/10.0));
  }
}
@org.springframework.stereotype.Component class Listeners {
  private final DemandRepo demand; Listeners(DemandRepo d){demand=d;}
  @RabbitListener(queues="pricing.rides") public void on(Event e){
    long id=e.num("rideId");
    if(!e.type().equals("RideRequested")) demand.save(new Demand(id,false));
    else if(!demand.existsById(id)) demand.save(new Demand(id,true));
  }
}
