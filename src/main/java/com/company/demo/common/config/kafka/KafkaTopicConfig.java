package com.company.demo.common.config.kafka;

import com.company.demo.common.constant.KafkaTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
public class KafkaTopicConfig {

    /**
     * coupon-issued 파티션 수 = group 마다 동시에 일할 수 있는 consumer 의 최대 수.
     * 토픽이 이미 있고 파티션이 더 적으면 KafkaAdmin 이 기동 시 이 값까지 늘린다 (줄이지는 못함).
     * 메시지 key 를 쓰지 않으므로 파티션을 늘려도 순서 보장 문제는 없다.
     */
    @Value("${coupon.kafka.coupon-issued.partitions:6}")
    private int couponIssuedPartitions;

    @Value("${coupon.kafka.replicas:1}")
    private int replicas;

    @Bean
    public KafkaAdmin.NewTopics couponRequestTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(KafkaTopic.COUPON_ISSUED)
                        .partitions(couponIssuedPartitions)
                        .replicas(replicas)
                        .build(),
                // DeadLetterPublishingRecoverer 가 항상 partition 0 으로 보내므로 1개면 충분
                TopicBuilder.name(KafkaTopic.COUPON_ISSUED + ".DLT")
                        .partitions(1)
                        .replicas(replicas)
                        .build()
        );
    }
}
