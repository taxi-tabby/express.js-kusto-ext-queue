import { cuts } from '../contract/cuts';
import { on } from '../support/brokers';

on('redis', cuts);
